from setuptools import find_packages, setup

if __name__ == "__main__":
    setup(
        name="dagster-testing",
        version="0.1.0",
        packages=find_packages(exclude=["dagster_testing_tests"]),
        python_requires=">=3.10,<3.15",
        install_requires=[
            "dagster",
            "dagster-cloud",
            "dagster-dbt",
            "dbt-duckdb",
            "dbt-postgres",
            "duckdb",
            "psycopg2-binary",
            "reportlab",
            "python-dotenv",
        ],
        extras_require={
            "dev": [
                "dagster-webserver",
                "pytest",
            ]
        },
    )
