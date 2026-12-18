import unittest

from app import analysis, config, ingestion
from app.errors import MacroLensError


class FoundationTests(unittest.TestCase):
    def test_application_packages_and_configuration_home_import(self):
        self.assertEqual("app.analysis", analysis.__name__)
        self.assertEqual("app.config", config.__name__)
        self.assertEqual("app.ingestion", ingestion.__name__)

    def test_shared_error_is_a_standard_exception(self):
        class IngestionError(MacroLensError):
            pass

        error = IngestionError("invalid input")

        self.assertIsInstance(error, Exception)
        self.assertEqual("invalid input", str(error))


if __name__ == "__main__":
    unittest.main()