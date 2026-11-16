"""Entry point:  python -m wsoc scrape|games|logs|list-teams"""
import sys

from wsoc.cli import main

if __name__ == '__main__':
    sys.exit(main())
