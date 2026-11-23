import ast
import sys
import unittest
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "Data_Generation"))
import generators


class SilverSchemaCoverageTests(unittest.TestCase):
    def test_every_simulator_system_has_a_silver_schema(self):
        source_path = PROJECT_ROOT / "Lakehouse" / "spark" / "jobs" / "silver_clean.py"
        tree = ast.parse(source_path.read_text(encoding="utf-8"))
        schema_assignment = next(
            node
            for node in tree.body
            if isinstance(node, ast.Assign)
            and any(
                isinstance(target, ast.Name) and target.id == "SCHEMAS"
                for target in node.targets
            )
        )
        silver_systems = {key.value for key in schema_assignment.value.keys}
        simulator_systems = {system["id"] for system in generators.SYSTEMS}

        self.assertEqual(simulator_systems - silver_systems, set())


if __name__ == "__main__":
    unittest.main()
