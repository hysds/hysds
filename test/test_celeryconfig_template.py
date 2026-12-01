"""configs/celery/celeryconfig.py.tmpl as sdscli renders it: Jinja with the
default Undefined, and a context loaded from ~/.sds/config (YAML)."""

import ast
import os
import unittest
from unittest import mock

import jinja2
import redis
from celery import Celery, states
from celery.backends.redis import RedisBackend

TEMPLATE_DIR = os.path.join(os.path.dirname(__file__), "..", "configs", "celery")
TEMPLATE = "celeryconfig.py.tmpl"


def render(**sds_config):
    """Render with only the ES hosts set (the template calls string methods on
    them); everything else is undefined, as when ~/.sds/config omits it."""
    env = jinja2.Environment(loader=jinja2.FileSystemLoader(TEMPLATE_DIR))
    context = {
        "MOZART_ES_PVT_IP": "127.0.0.1",
        "GRQ_ES_PVT_IP": "127.0.0.1",
        "METRICS_ES_PVT_IP": "127.0.0.1",
        **sds_config,
    }
    return env.get_template(TEMPLATE).render(**context)


def assigned(rendered, name):
    for node in ast.parse(rendered).body:
        if isinstance(node, ast.Assign) and any(
            isinstance(t, ast.Name) and t.id == name for t in node.targets
        ):
            return ast.literal_eval(node.value)
    raise AssertionError(f"{name} not assigned in the rendered celeryconfig")


def assigned_names(rendered):
    return {t.id for node in ast.parse(rendered).body if isinstance(node, ast.Assign)
            for t in node.targets if isinstance(t, ast.Name)}


class TestUserRulesSettings(unittest.TestCase):
    def test_defaults_when_unset(self):
        rendered = render()
        self.assertIs(assigned(rendered, "USER_RULES_SEND_INDEX"), False)
        self.assertEqual(assigned(rendered, "DATASET_INDEX_PREFIX"), "grq")

    def test_send_index_only_for_a_yaml_true(self):
        self.assertIs(assigned(render(USER_RULES_SEND_INDEX=True),
                               "USER_RULES_SEND_INDEX"), True)
        # anything else renders False, never an invalid Python name
        for value in (False, None, "true", "yes", 1):
            rendered = render(USER_RULES_SEND_INDEX=value)
            self.assertIs(assigned(rendered, "USER_RULES_SEND_INDEX"), False, value)

    def test_dataset_index_prefix_override(self):
        rendered = render(DATASET_INDEX_PREFIX="mygrq")
        self.assertEqual(assigned(rendered, "DATASET_INDEX_PREFIX"), "mygrq")


class TestRedisSocketSettings(unittest.TestCase):
    def test_finite_defaults(self):
        rendered = render()
        self.assertEqual(assigned(rendered, "REDIS_SOCKET_TIMEOUT"), 30)
        self.assertEqual(assigned(rendered, "REDIS_SOCKET_CONNECT_TIMEOUT"), 10)
        self.assertEqual(assigned(rendered, "REDIS_HEALTH_CHECK_INTERVAL"), 30)


class TestResultBackendSettings(unittest.TestCase):
    """The result backend's Redis calls, e.g. the STARTED write trace_task makes
    before run_job, give up on a stall and retry instead of failing the task."""

    SETTINGS = ("redis_socket_timeout", "redis_socket_connect_timeout",
                "result_backend_always_retry", "result_backend_max_retries")

    def backend(self, **settings):
        app = Celery(set_as_current=False)
        app.conf.update(settings)
        return RedisBackend(app=app, url="rediss://127.0.0.1/0?ssl_cert_reqs=none")

    def rendered_backend(self):
        # every one of these the template assigns, so a cap added later is seen
        rendered = render()
        names = assigned_names(rendered)
        return self.backend(**{n: assigned(rendered, n) for n in self.SETTINGS if n in names})

    def test_finite_defaults(self):
        rendered = render()
        self.assertEqual(assigned(rendered, "redis_socket_timeout"), 30)
        self.assertEqual(assigned(rendered, "redis_socket_connect_timeout"), 10)
        self.assertIs(assigned(rendered, "result_backend_always_retry"), True)
        # no retry cap: a worker that gives up drops this job and the next ones
        self.assertNotIn("result_backend_max_retries", assigned_names(rendered))

    def test_celery_redis_backend_reads_them(self):
        # a misspelled setting name would be ignored silently
        backend = self.rendered_backend()
        self.assertIs(backend.always_retry, True)
        self.assertEqual(backend.max_retries, float("inf"))
        self.assertEqual(backend.connparams["socket_timeout"], 30)
        self.assertEqual(backend.connparams["socket_connect_timeout"], 10)
        self.assertTrue(backend.exception_safe_to_retry(
            redis.exceptions.TimeoutError("Timeout connecting to server")))

    def test_started_write_retried_after_a_timeout(self):
        backend = self.rendered_backend()
        stalled = redis.exceptions.TimeoutError("Timeout connecting to server")
        with mock.patch.object(backend, "get", side_effect=[stalled, None]) as get, \
                mock.patch.object(backend, "_set_with_state") as set_with_state, \
                mock.patch.object(backend, "_sleep"):
            backend.store_result("task-id", {"pid": 1, "hostname": "h"}, states.STARTED)
        self.assertEqual(get.call_count, 2)
        set_with_state.assert_called_once()

    def test_retries_are_not_capped(self):
        # a Redis that stays away for many attempts still gets the write in
        backend = self.rendered_backend()
        stalled = redis.exceptions.TimeoutError("Timeout connecting to server")
        with mock.patch.object(backend, "get", side_effect=[stalled] * 25 + [None]) as get, \
                mock.patch.object(backend, "_set_with_state") as set_with_state, \
                mock.patch.object(backend, "_sleep"):
            backend.store_result("task-id", {"pid": 1, "hostname": "h"}, states.STARTED)
        self.assertEqual(get.call_count, 26)
        set_with_state.assert_called_once()

    def test_celery_defaults_fail_the_started_write(self):
        # what the settings above replace: one stalled call fails the task
        backend = self.backend()
        stalled = redis.exceptions.TimeoutError("Timeout connecting to server")
        with mock.patch.object(backend, "get", side_effect=stalled):
            with self.assertRaises(redis.exceptions.TimeoutError):
                backend.store_result("task-id", {"pid": 1, "hostname": "h"}, states.STARTED)


if __name__ == "__main__":
    unittest.main()
