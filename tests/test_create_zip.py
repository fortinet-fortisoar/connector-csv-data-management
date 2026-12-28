import importlib.util
import os
import pathlib
import sys
import tempfile
import types
import unittest

import pandas as pd


def _load_extract_module():
    pkg_dir = pathlib.Path(__file__).resolve().parent.parent / "csv-data-management"
    stubs = {}
    connectors = types.ModuleType("connectors")
    connectors_core = types.ModuleType("connectors.core")
    connectors_conn = types.ModuleType("connectors.core.connector")

    class ConnectorError(Exception):
        pass

    connectors_conn.get_logger = lambda name: __import__("logging").getLogger(name)
    connectors_conn.ConnectorError = ConnectorError
    integrations = types.ModuleType("integrations")
    integrations_ch = types.ModuleType("integrations.crudhub")
    integrations_ch.make_request = lambda *a, **k: {}
    integrations_ch.make_file_upload_request = lambda *a, **k: {}
    cyops = types.ModuleType("connectors.cyops_utilities")
    cyops_b = types.ModuleType("connectors.cyops_utilities.builtins")
    recorded = []

    def fake_attach(filename, name, description):
        recorded.append((filename, name, os.path.exists(filename)))
        return {"filename": filename, "name": name}

    cyops_b.create_cyops_attachment = fake_attach
    cyops_b.download_file_from_cyops = lambda *a, **k: {}
    polars_stub = types.ModuleType("polars")
    defusedcsv_stub = types.ModuleType("defusedcsv")

    pkg = types.ModuleType("csv_dm_pkg")
    pkg.__path__ = [str(pkg_dir)]

    for k, v in {
        "connectors": connectors,
        "connectors.core": connectors_core,
        "connectors.core.connector": connectors_conn,
        "integrations": integrations,
        "integrations.crudhub": integrations_ch,
        "connectors.cyops_utilities": cyops,
        "connectors.cyops_utilities.builtins": cyops_b,
        "polars": polars_stub,
        "defusedcsv": defusedcsv_stub,
        "csv_dm_pkg": pkg,
    }.items():
        stubs[k] = sys.modules.get(k)
        sys.modules[k] = v

    const_spec = importlib.util.spec_from_file_location("csv_dm_pkg.constants", pkg_dir / "constants.py")
    const_mod = importlib.util.module_from_spec(const_spec)
    sys.modules["csv_dm_pkg.constants"] = const_mod
    const_spec.loader.exec_module(const_mod)

    spec = importlib.util.spec_from_file_location("csv_dm_pkg.extract_data_from_csv", pkg_dir / "extract_data_from_csv.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules["csv_dm_pkg.extract_data_from_csv"] = mod
    spec.loader.exec_module(mod)
    mod.tempfile = tempfile
    return mod, recorded


class TestOptionalZipCreation(unittest.TestCase):
    def test_df_to_csv_respects_create_zip_flag(self):
        mod, recorded = _load_extract_module()
        df = pd.DataFrame([{"col1": "a", "col2": "b"}])
        mod._df_to_csv(df, "report_zipped", create_zip=True)
        mod._df_to_csv(df, "report_plain", create_zip=False)

        self.assertEqual(len(recorded), 2)
        self.assertTrue(recorded[0][0].endswith(".zip") and recorded[0][2])
        self.assertTrue(recorded[1][0].endswith(".csv") and recorded[1][2])


if __name__ == "__main__":
    unittest.main()
