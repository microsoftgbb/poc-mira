import importlib.util
import unittest
from pathlib import Path


SPEC = importlib.util.spec_from_file_location(
    "prepare_access", Path(__file__).resolve().parents[1] / "prepare_access.py"
)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class AccessParametersTests(unittest.TestCase):
    def values(self, **changes):
        values = {
            "source": "example/utility/knowledge",
            "organization": "example-utility",
            "cache": "redis-example",
            "runtime_object_id": "11111111-1111-4111-8111-111111111111",
            "publisher_identity": "id-procedure-publisher",
            "location": "swedencentral",
            "github_repository": "example/mira",
            "github_environment": "procedure-content-production",
            "enable_github_publisher": True,
        }
        values.update(changes)
        return values

    def test_reader_has_no_mutation_or_unscoped_data_permissions(self):
        result = MODULE.parameters(**self.values())["parameters"]
        reader = set(result["runtimeAccessString"]["value"].split())
        self.assertTrue({"+getrange", "+sismember", "+subscribe"} <= reader)
        self.assertFalse(
            {"+@all", "+@write", "+set", "+eval", "+publish", "~*", "&*"} & reader
        )
        prefix = MODULE.Keys(
            "example/utility/knowledge", "example-utility"
        ).prefix
        self.assertIn(f"~{prefix}active", reader)
        self.assertIn(f"&{prefix}events", reader)
        writer = set(result["publisherAccessString"]["value"].split())
        self.assertTrue({"+set", "+eval", "+sadd", "+publish"} <= writer)
        self.assertFalse({"+del", "+srem", "+expire", "+flushall"} & writer)

    def test_different_organizations_have_disjoint_scopes(self):
        first = MODULE.access_strings("example/utility/knowledge", "first")[0]
        second = MODULE.access_strings("example/utility/knowledge", "second")[0]
        first_keys = {value for value in first.split() if value.startswith(("~", "&"))}
        second_keys = {value for value in second.split() if value.startswith(("~", "&"))}
        self.assertFalse(first_keys & second_keys)

    def test_publisher_federation_requires_explicit_opt_in(self):
        values = self.values()
        del values["enable_github_publisher"]
        with self.assertRaisesRegex(ValueError, "explicit publisher federation"):
            MODULE.parameters(**values)

    def test_invalid_deployment_identifiers_are_rejected(self):
        for field, value in (
            ("cache", "redis name"),
            ("runtime_object_id", "not-an-object-id"),
            ("runtime_object_id", "00000000-0000-0000-0000-000000000000"),
            ("github_repository", "https://github.com/example/mira"),
            ("github_environment", "production:unrestricted"),
            ("publisher_identity", "../identity"),
            ("location", "Sweden Central"),
        ):
            with self.subTest(field=field):
                with self.assertRaises(ValueError):
                    MODULE.parameters(**self.values(**{field: value}))

    def test_aks_publisher_requires_exact_separate_federation(self):
        issuer = (
            "https://swedencentral.oic.prod-aks.azure.com/"
            "11111111-1111-4111-8111-111111111111/"
            "22222222-2222-4222-8222-222222222222/"
        )
        result = MODULE.parameters(**self.values(
            enable_github_publisher=False, publisher_aks_issuer=issuer,
        ))["parameters"]
        self.assertFalse(result["enableGitHubPublisher"]["value"])
        self.assertEqual(result["publisherAksIssuer"]["value"], issuer)
        for changes in (
            {"enable_github_publisher": False},
            {"publisher_aks_issuer": issuer.replace("https:", "http:")},
            {"publisher_aks_issuer": issuer + "?untrusted=true"},
            {"publisher_aks_issuer": issuer, "publisher_aks_subject": "*"},
            {
                "publisher_aks_issuer": issuer,
                "publisher_aks_subject":
                    "system:serviceaccount:operator-router-aks:operator-router",
            },
        ):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                MODULE.parameters(**self.values(**changes))


if __name__ == "__main__":
    unittest.main()
