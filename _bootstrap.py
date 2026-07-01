# make the dwh package importable when running scripts directly
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "src"))
