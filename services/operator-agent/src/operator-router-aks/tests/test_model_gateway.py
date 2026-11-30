import importlib.util
import os
import sys
import unittest
from contextlib import ExitStack
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from model_gateway import ModelGatewayConfig, ModelGatewayInvalid
from router_tracing import TracingInvalid

PROJECT = "https://foundry.example/api/projects/waypoint-project"
GATEWAY = "https://gateway.example/native-api/api/projects/waypoint-project"
TEST_KEY = "fixture-subscription-key"
BASE_URL = "https://example-gateway.azure-api.net/default/models/openai/v1"


def gateway_environment(endpoint=GATEWAY, key=TEST_KEY):
    return {
        "FOUNDRY_MODEL_GATEWAY_ENDPOINT": endpoint,
        "FOUNDRY_MODEL_GATEWAY_API_KEY": key,
    }


def responses_environment(endpoint=BASE_URL, key=TEST_KEY):
    return {
        "FOUNDRY_MODEL_GATEWAY_BASE_URL": endpoint,
        "FOUNDRY_MODEL_GATEWAY_API_KEY": key,
    }


class ModelGatewayConfigTests(unittest.TestCase):
    def test_absent_gateway_preserves_existing_direct_configuration(self):
        self.assertIsNone(ModelGatewayConfig.from_environment(PROJECT, {}))
        # No new validation or normalization of a disabled feature's legacy inputs.
        self.assertIsNone(ModelGatewayConfig.from_environment("legacy-direct-value", {}))

    def test_enabled_gateway_retains_project_identity_and_secret_is_not_in_repr(self):
        config = ModelGatewayConfig.from_environment(PROJECT, gateway_environment())
        self.assertEqual(config.project_endpoint, GATEWAY)
        self.assertEqual(config.api_key, TEST_KEY)
        self.assertNotIn(TEST_KEY, repr(config))

    def test_explicit_https_port_and_single_trailing_slash_are_supported(self):
        endpoint = GATEWAY.replace("gateway.example/", "gateway.example:443/") + "/"
        config = ModelGatewayConfig.from_environment(PROJECT + "/", gateway_environment(endpoint))
        self.assertEqual(config.project_endpoint, endpoint.rstrip("/"))

    def test_missing_or_empty_pair_is_invalid_instead_of_disabled(self):
        for environment in (
            {"FOUNDRY_MODEL_GATEWAY_ENDPOINT": GATEWAY},
            {"FOUNDRY_MODEL_GATEWAY_API_KEY": TEST_KEY},
            gateway_environment("", TEST_KEY), gateway_environment(GATEWAY, ""),
            gateway_environment("", ""), gateway_environment(" ", " "),
        ):
            with self.subTest(fields=list(environment)), self.assertRaises(ModelGatewayInvalid):
                ModelGatewayConfig.from_environment(PROJECT, environment)

    def test_malformed_gateway_urls_are_rejected(self):
        invalid = [
            GATEWAY.replace("https:", "http:"),
            GATEWAY.replace("https:", "file:"),
            "//gateway.example/native-api/api/projects/waypoint-project",
            " " + GATEWAY, GATEWAY + " ", GATEWAY + "\r\nInjected: header",
            GATEWAY + "?", GATEWAY + "?key=value", GATEWAY + "#", GATEWAY + "#fragment",
            GATEWAY.replace("gateway.example", "user:password@gateway.example"),
            GATEWAY.replace("gateway.example", "@gateway.example"),
            GATEWAY.replace("gateway.example", "gateway.example:"),
            GATEWAY.replace("gateway.example", "gateway.example:invalid"),
            GATEWAY.replace("gateway.example", "gateway.example:65536"),
            GATEWAY.replace("gateway.example", "gateway.example:0"),
            GATEWAY.replace("gateway.example", "bad_host.example"),
            GATEWAY.replace("gateway.example", "gateway..example"),
            GATEWAY.replace("gateway.example", "[invalid-ipv6]"),
            GATEWAY.replace("/native-api/", "/native-api//"),
            GATEWAY.replace("/native-api/", "/native-api/../"),
            GATEWAY.replace("/native-api/", "/native-api/./"),
            GATEWAY.replace("/native-api/", "/native-api\\"),
            GATEWAY.replace("waypoint-project", "%77aypoint-project"),
            GATEWAY + "\x00",
        ]
        for endpoint in invalid:
            with self.subTest(endpoint=endpoint), self.assertRaises(ModelGatewayInvalid):
                ModelGatewayConfig.from_environment(PROJECT, gateway_environment(endpoint))

    def test_project_mismatch_and_double_openai_path_are_rejected(self):
        for endpoint in (
            GATEWAY.replace("waypoint-project", "another-project"),
            GATEWAY.replace("waypoint-project", "waypoint-project-extra"),
            GATEWAY.replace("waypoint-project", "Waypoint-project"),
            GATEWAY.replace("/api/projects/", "/projects/"),
            GATEWAY.replace("/native-api/", "/api/projects/other/"),
            GATEWAY + "/openai/v1",
            GATEWAY + "/agents/agent-name",
        ):
            with self.subTest(endpoint=endpoint), self.assertRaises(ModelGatewayInvalid):
                ModelGatewayConfig.from_environment(PROJECT, gateway_environment(endpoint))

    def test_original_project_must_be_valid_when_gateway_is_enabled(self):
        for endpoint in (
            "http://foundry.example/api/projects/waypoint-project",
            PROJECT + "?query", PROJECT + "/openai/v1",
            "https://foundry.example/projects/waypoint-project",
            "https://foundry.example/api/projects/",
        ):
            with self.subTest(endpoint=endpoint), self.assertRaises(ModelGatewayInvalid):
                ModelGatewayConfig.from_environment(endpoint, gateway_environment())

    def test_header_injection_whitespace_and_oversize_keys_are_rejected_and_redacted(self):
        for key in (
            "", " " + TEST_KEY, TEST_KEY + " ", TEST_KEY + "\r\nInjected: value",
            TEST_KEY + "\n", "test\tkey", "test key", "test\x00key", "test\x7fkey",
            "test\u00a0key", "test\u2603key", "x" * 513,
        ):
            with self.subTest(length=len(key)):
                with self.assertRaises(ModelGatewayInvalid) as raised:
                    ModelGatewayConfig.from_environment(PROJECT, gateway_environment(key=key))
                self.assertNotIn(TEST_KEY, str(raised.exception))

    def test_environment_lookup_is_explicit_and_secret_safe(self):
        with patch.dict(os.environ, gateway_environment(), clear=True):
            config = ModelGatewayConfig.from_environment(PROJECT)
        self.assertEqual(config.project_endpoint, GATEWAY)
        with self.assertRaises(ModelGatewayInvalid) as raised:
            ModelGatewayConfig.from_environment(
                PROJECT, gateway_environment(GATEWAY.replace("gateway.example", TEST_KEY + "@gateway.example")),
            )
        self.assertNotIn(TEST_KEY, str(raised.exception))

    def test_model_base_url_selects_distinct_mode_without_project_alias(self):
        for endpoint in (BASE_URL, BASE_URL + "/", BASE_URL.replace(".net/", ".net:443/")):
            with self.subTest(endpoint=endpoint):
                config = ModelGatewayConfig.from_environment(PROJECT, responses_environment(endpoint))
                self.assertIsNone(config.project_endpoint)
                self.assertEqual(config.base_url, endpoint.rstrip("/"))
                self.assertEqual(config.api_key, TEST_KEY)
                self.assertNotIn(TEST_KEY, repr(config))

    def test_base_url_cannot_weaken_legacy_project_validation(self):
        with self.assertRaises(ModelGatewayInvalid):
            ModelGatewayConfig.from_environment(PROJECT, gateway_environment(BASE_URL))
        with self.assertRaises(ModelGatewayInvalid):
            ModelGatewayConfig.from_environment(PROJECT, responses_environment(GATEWAY))

    def test_ambiguous_and_partial_model_only_configuration_fails(self):
        for environment in (
            {"FOUNDRY_MODEL_GATEWAY_BASE_URL": BASE_URL},
            responses_environment("", TEST_KEY),
            responses_environment(BASE_URL, ""),
            {**responses_environment(), "FOUNDRY_MODEL_GATEWAY_ENDPOINT": GATEWAY},
            {**responses_environment(), "FOUNDRY_MODEL_GATEWAY_ENDPOINT": ""},
            {**gateway_environment(), "FOUNDRY_MODEL_GATEWAY_BASE_URL": ""},
        ):
            with self.subTest(fields=list(environment)), self.assertRaises(ModelGatewayInvalid):
                ModelGatewayConfig.from_environment(PROJECT, environment)

    def test_model_only_rejects_url_aliases_and_wrong_routes_without_secret_errors(self):
        for endpoint in (
            BASE_URL.replace("https:", "http:"),
            BASE_URL.replace("example-gateway.azure-api.net", "192.0.2.10"),
            BASE_URL.replace(".azure-api.net", ".privatelink.azure-api.net"),
            BASE_URL.replace(".net/", ".net:8443/"),
            BASE_URL.replace("example-gateway.", "bad_host."),
            BASE_URL.replace("example-gateway.", "user:" + TEST_KEY + "@example-gateway."),
            BASE_URL.replace("/default/", "/other/"),
            BASE_URL.replace("/models/", "//models/"),
            BASE_URL.replace("/models/", "/%6dodels/"),
            BASE_URL.replace("/models/", "/../models/"),
            BASE_URL + "/responses", BASE_URL + "/chat/completions",
            BASE_URL + "?", BASE_URL + "#", BASE_URL + "?api-key=" + TEST_KEY,
            BASE_URL + "\r\n", " " + BASE_URL, BASE_URL + " ",
        ):
            with self.subTest(endpoint_length=len(endpoint)):
                with self.assertRaises(ModelGatewayInvalid) as error:
                    ModelGatewayConfig.from_environment(PROJECT, responses_environment(endpoint))
                self.assertNotIn(TEST_KEY, str(error.exception))
        for key in (TEST_KEY + "\n", TEST_KEY + " ", "x" * 513):
            with self.assertRaises(ModelGatewayInvalid):
                ModelGatewayConfig.from_environment(PROJECT, responses_environment(key=key))
        with self.assertRaises(ModelGatewayInvalid):
            ModelGatewayConfig.from_environment(BASE_URL, responses_environment())


class ModelGatewayWiringTests(unittest.TestCase):
    def setUp(self):
        self.context = ExitStack()
        self.addCleanup(self.context.close)
        self.credential = Mock(name="original-workload-credential")
        self.model_client = object()
        self.client_factory = Mock(return_value=self.model_client)
        self.agent_factory = Mock(return_value=object())
        self.server = Mock()
        self.server_factory = Mock(return_value=self.server)
        self.credential_factory = Mock(return_value=self.credential)

        def module(name, **attributes):
            value = ModuleType(name)
            value.__dict__.update(attributes)
            return value

        fake_modules = {
            "agent_framework": module(
                "agent_framework", Agent=self.agent_factory,
                tool=lambda **kwargs: lambda function: function,
            ),
            "agent_framework.foundry": module(
                "agent_framework.foundry", FoundryChatClient=self.client_factory,
            ),
            "agent_framework.observability": module(
                "agent_framework.observability", disable_instrumentation=Mock(),
            ),
            "agent_framework_foundry_hosting": module(
                "agent_framework_foundry_hosting", ResponsesHostServer=self.server_factory,
            ),
            "azure": module("azure"),
            "azure.ai": module("azure.ai"),
            "azure.ai.agentserver": module("azure.ai.agentserver"),
            "azure.ai.agentserver.responses": module(
                "azure.ai.agentserver.responses", InMemoryResponseProvider=Mock(),
            ),
            "azure.core": module("azure.core"),
            "azure.core.credentials": module("azure.core.credentials", TokenCredential=object),
            "azure.identity": module(
                "azure.identity", DefaultAzureCredential=self.credential_factory,
            ),
            "dotenv": module("dotenv", load_dotenv=Mock()),
            "shifts_client": module(
                "shifts_client", DEFAULT_TEAM_NAME="fixture-team",
                SCHEDULING_GROUP_NAME="fixture-group", ShiftsUnavailable=RuntimeError,
                get_shift_schedule=Mock(),
            ),
            "workiq_client": module(
                "workiq_client", WorkIQUnavailable=RuntimeError, ask_workiq=Mock(),
            ),
        }
        self.context.enter_context(patch.dict(sys.modules, fake_modules))
        self.context.enter_context(patch.dict(os.environ, {
            "FOUNDRY_PROJECT_ENDPOINT": PROJECT,
            "AZURE_AI_MODEL_DEPLOYMENT_NAME": "gpt-5-mini",
            "WORKIQ_APP_ID": "synthetic-application",
            "WORKIQ_TENANT_ID": "synthetic-tenant",
        }, clear=True))
        self.context.enter_context(patch("logging.basicConfig"))
        spec = importlib.util.spec_from_file_location("model_gateway_main_test", ROOT / "main.py")
        self.router = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.router)
        self.context.enter_context(patch.object(self.router, "install_router_tracing"))

    def assert_original_downstream_tools(self):
        tools = self.agent_factory.call_args.kwargs["tools"]
        with patch.object(self.router, "_call_downstream_agent", return_value="fixture-result") as call:
            self.assertEqual(tools[0]("fixture question"), "fixture-result")
            call.assert_called_with(
                PROJECT, "assurance-orchestrator", self.credential, "fixture question",
            )
            self.assertEqual(tools[1]("fixture question"), "fixture-result")
            call.assert_called_with(
                PROJECT, "collaboration-evidence-expert", self.credential, "fixture question",
            )

    def test_disabled_gateway_keeps_original_constructor_and_tool_authority(self):
        self.router.main()
        self.client_factory.assert_called_once_with(
            project_endpoint=PROJECT, model="gpt-5-mini", credential=self.credential,
        )
        self.assertIs(self.agent_factory.call_args.kwargs["client"], self.model_client)
        self.assert_original_downstream_tools()
        self.server.run.assert_called_once()
        self.credential.get_token.assert_not_called()

    def test_missing_delegated_identity_never_calls_workiq_or_graph(self):
        self.router.main()
        tools = self.agent_factory.call_args.kwargs["tools"]
        with (
            patch.object(self.router, "WORKIQ_APP_ID", ""),
            patch.object(self.router, "ask_workiq") as workiq,
            patch.object(self.router, "get_shift_schedule") as graph,
        ):
            self.assertIn("not available", tools[2]("fixture question"))
            self.assertIn("isn't available", tools[3]())
        workiq.assert_not_called()
        graph.assert_not_called()

    def test_enabled_gateway_only_changes_model_endpoint_and_default_headers(self):
        os.environ.update(gateway_environment())
        self.router.main()
        self.client_factory.assert_called_once_with(
            project_endpoint=GATEWAY, model="gpt-5-mini", credential=self.credential,
            default_headers={"api-key": TEST_KEY},
        )
        self.assert_original_downstream_tools()
        self.server.run.assert_called_once()
        self.credential.get_token.assert_not_called()

    def test_enabled_gateway_never_adds_key_to_actual_downstream_http_calls(self):
        os.environ.update(gateway_environment())
        self.router.main()
        self.credential.get_token.return_value = SimpleNamespace(token="fixture-entra-token")
        response = Mock()
        response.json.return_value = {"output_text": "fixture-answer"}
        with patch.object(self.router.httpx, "post", return_value=response) as post:
            tool = self.agent_factory.call_args.kwargs["tools"][0]
            self.assertEqual(tool("fixture question"), "fixture-answer")
        request = post.call_args
        self.assertTrue(request.args[0].startswith(PROJECT + "/agents/assurance-orchestrator/"))
        self.assertEqual(request.kwargs["headers"], {
            "Authorization": "Bearer fixture-entra-token", "Content-Type": "application/json",
        })
        self.credential.get_token.assert_called_once_with("https://ai.azure.com/.default")

    def test_incomplete_gateway_fails_before_credentials_clients_or_server_start(self):
        os.environ["FOUNDRY_MODEL_GATEWAY_ENDPOINT"] = GATEWAY
        with self.assertRaises(ModelGatewayInvalid):
            self.router.main()
        self.credential_factory.assert_not_called()
        self.client_factory.assert_not_called()
        self.server_factory.assert_not_called()

    def test_mismatched_gateway_project_never_falls_back_to_direct_client(self):
        os.environ.update(gateway_environment(GATEWAY.replace("waypoint-project", "other-project")))
        with self.assertRaises(ModelGatewayInvalid):
            self.router.main()
        self.client_factory.assert_not_called()
        self.credential_factory.assert_not_called()
        self.server_factory.assert_not_called()

    def test_sdk_gateway_construction_failure_does_not_retry_direct_foundry(self):
        os.environ.update(gateway_environment())
        self.client_factory.side_effect = RuntimeError("fixture SDK connection failure")
        with self.assertRaisesRegex(RuntimeError, "fixture SDK connection failure"):
            self.router.main()
        self.client_factory.assert_called_once()
        self.assertEqual(self.client_factory.call_args.kwargs["project_endpoint"], GATEWAY)
        self.server_factory.assert_not_called()

    def test_enabled_tracing_uses_model_project_extension_and_disables_sdk_capture(self):
        os.environ.update(gateway_environment())
        os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"] = "http://collector:4318"
        telemetry, project = Mock(), object()
        with (
            patch.object(self.router, "RouterTracing", return_value=telemetry),
            patch.object(self.router, "traced_project_client", return_value=project) as factory,
        ):
            self.router.main()
        factory.assert_called_once_with(GATEWAY, self.credential, telemetry)
        self.client_factory.assert_called_once_with(
            project_endpoint=GATEWAY, model="gpt-5-mini", credential=self.credential,
            default_headers={"api-key": TEST_KEY}, project_client=project,
        )
        self.assertIsNone(self.server_factory.call_args.kwargs["configure_observability"])
        self.router.install_router_tracing.assert_called_once_with(self.server, telemetry)
        sys.modules["agent_framework.observability"].disable_instrumentation.assert_called_once()
        telemetry.shutdown.assert_called_once()

    def test_invalid_tracing_fails_before_credentials_or_model(self):
        os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"] = "http://user:secret@collector"
        with self.assertRaises(TracingInvalid):
            self.router.main()
        self.credential_factory.assert_not_called()
        self.client_factory.assert_not_called()

    def test_model_only_uses_responses_adapter_without_foundry_model_or_project_client(self):
        os.environ.update(responses_environment())
        with (
            patch.object(self.router, "responses_gateway_client", return_value=self.model_client) as factory,
            patch.object(self.router, "traced_project_client") as project_factory,
        ):
            self.router.main()
        config, model, telemetry = factory.call_args.args
        self.assertEqual(config.base_url, BASE_URL)
        self.assertIsNone(config.project_endpoint)
        self.assertEqual(model, "gpt-5-mini")
        self.assertIsNone(telemetry)
        self.assertIs(self.agent_factory.call_args.kwargs["client"], self.model_client)
        self.assertEqual(self.agent_factory.call_args.kwargs["default_options"], {
            "store": False, "reasoning": {"effort": "minimal"},
        })
        self.client_factory.assert_not_called()
        project_factory.assert_not_called()
        self.assert_original_downstream_tools()
        self.credential.get_token.assert_not_called()
        self.server.run.assert_called_once()

    def test_model_only_tracing_is_passed_without_replacing_tool_authority(self):
        os.environ.update(responses_environment())
        os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"] = "http://collector:4318"
        telemetry = MagicMock()
        with (
            patch.object(self.router, "RouterTracing", return_value=telemetry),
            patch.object(self.router, "responses_gateway_client", return_value=self.model_client) as factory,
            patch.object(self.router, "traced_project_client") as project_factory,
        ):
            self.router.main()
        self.assertIs(factory.call_args.args[2], telemetry)
        project_factory.assert_not_called()
        self.client_factory.assert_not_called()
        self.assert_original_downstream_tools()
        self.router.install_router_tracing.assert_called_once_with(self.server, telemetry)
        self.assertIsNone(self.server_factory.call_args.kwargs["configure_observability"])
        sys.modules["agent_framework.observability"].disable_instrumentation.assert_called_once()
        telemetry.shutdown.assert_called_once()

    def test_model_only_sdk_failure_cannot_fall_back_to_legacy_or_direct(self):
        os.environ.update(responses_environment())
        with patch.object(
            self.router, "responses_gateway_client", side_effect=RuntimeError("fixture SDK failure"),
        ) as factory:
            with self.assertRaisesRegex(RuntimeError, "fixture SDK failure"):
                self.router.main()
        factory.assert_called_once()
        self.client_factory.assert_not_called()
        self.server_factory.assert_not_called()

    def test_model_only_keeps_downstream_http_workiq_and_graph_inputs_unchanged(self):
        os.environ.update(responses_environment())
        with patch.object(self.router, "responses_gateway_client", return_value=self.model_client):
            self.router.main()
        tools = self.agent_factory.call_args.kwargs["tools"]
        self.credential.get_token.return_value = SimpleNamespace(token="fixture-entra-token")
        response = Mock()
        response.json.return_value = {"output_text": "fixture-answer"}
        with patch.object(self.router.httpx, "post", return_value=response) as post:
            self.assertEqual(tools[0]("fixture question"), "fixture-answer")
        request = post.call_args
        self.assertTrue(request.args[0].startswith(PROJECT + "/agents/assurance-orchestrator/"))
        self.assertEqual(set(request.kwargs["headers"]), {"Authorization", "Content-Type"})
        self.assertNotIn(TEST_KEY, repr(request))
        self.credential.get_token.assert_called_once_with("https://ai.azure.com/.default")
        with (
            patch.object(self.router, "ask_workiq", return_value="workiq-result") as workiq,
            patch.object(self.router, "get_shift_schedule", return_value="graph-result") as graph,
        ):
            self.assertEqual(tools[2]("fixture question"), "workiq-result")
            self.assertEqual(tools[3](active_now=True), "graph-result")
        auth_args = (
            self.router.WORKIQ_APP_ID, self.router.WORKIQ_TENANT_ID, self.router.WORKIQ_CACHE_PATH,
        )
        workiq.assert_called_once_with("fixture question", *auth_args)
        graph.assert_called_once_with(None, *auth_args, active_now=True)

    def test_mixed_mode_fails_before_credential_client_or_server(self):
        os.environ.update({**gateway_environment(), **responses_environment()})
        with self.assertRaises(ModelGatewayInvalid):
            self.router.main()
        self.credential_factory.assert_not_called()
        self.client_factory.assert_not_called()
        self.server_factory.assert_not_called()
