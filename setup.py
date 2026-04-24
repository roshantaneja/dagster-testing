from setuptools import find_packages, setup

if __name__ == "__main__":
    setup(
        name="dagster-testing",
        packages=find_packages(exclude=["dagster_testing.tests"]),
        install_requires=[
            "dagster",
            "PyGithub",
            "matplotlib",
            "pandas",
            "nbconvert",
            "nbformat",
            "ipykernel",
            "jupytext",
            "reportlab",
            "python-dotenv",
        ],
        extras_require={"dev": ["dagit", "pytest"]},
    )