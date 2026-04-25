"""Enterprise LMS setup script."""

from setuptools import find_packages, setup

setup(
    name="enterprise-lms",
    version="2.5.0",
    description="Enterprise Learning Management System",
    author="Aarav Sharma, Priya Nair",
    author_email="aarav.sharma@lms-eng.internal",
    packages=find_packages(exclude=["tests*", "docs*"]),
    include_package_data=True,
    python_requires=">=3.12",
    install_requires=[
        "Flask>=3.1.3",
        "Flask-Login>=0.6.3",
        "Flask-SQLAlchemy>=3.1.1",
        "SQLAlchemy>=2.0.52",
        "Werkzeug>=3.1.8",
        "Jinja2>=3.1.6",
        "pydantic>=2.13.4",
        "reportlab>=5.0.1",
        "pandas>=3.0.5",
        "numpy>=2.5.2",
        "scikit-learn>=1.9.0",
        "scipy>=1.18.1",
        "openpyxl>=3.1.5",
        "python-dateutil>=2.9.0",
        "python-dotenv>=1.0.0",
        "PyYAML>=6.0.3",
        "requests>=2.31.0",
        "rich>=13.7.0",
        "dulwich>=1.2.14",
    ],
    entry_points={
        "console_scripts": [
            "lms=manage:cli",
        ],
    },
)
