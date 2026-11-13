# Enterprise Learning Management System - Installation Guide

This guide details how to install and configure the Enterprise LMS across **Windows, macOS, and Linux** systems using multiple supported dependency managers and environments.

---

## 📋 System Requirements

* **Python Version**: Python 3.11.x or Python 3.12.x
* **Operating System**: Windows 10/11, macOS 12+ (Monterey, Ventura, Sonoma), or Linux (Ubuntu 20.04+, Debian 11+, RHEL 8+)
* **Disk Space**: ~250 MB for source code, virtual environment, and local SQLite database
* **RAM**: 512 MB minimum (1 GB recommended for enterprise load)
* **External APIs**: **NONE** (100% self-contained local execution)

---

## 📦 Dependency Manifests & Lockfiles Reference

The project ships with complete, cross-compatible dependency manifests and deterministic lockfiles for all enterprise package managers:

| Ecosystem | Manifest File | Lockfile | Installation Command |
| :--- | :--- | :--- | :--- |
| **Standard Pip** | [`requirements.txt`](file:///requirements.txt) | [`requirements.lock`](file:///requirements.lock) | `pip install -r requirements.txt` or `pip install -r requirements.lock` |
| **Pipenv** | [`Pipfile`](file:///Pipfile) | [`Pipfile.lock`](file:///Pipfile.lock) | `pipenv install` or `pipenv sync` |
| **Poetry (PEP 518)** | [`pyproject.toml`](file:///pyproject.toml) | [`poetry.lock`](file:///poetry.lock) | `poetry install` |
| **Setuptools Package** | [`setup.py`](file:///setup.py) / [`setup.cfg`](file:///setup.cfg) | N/A | `pip install -e .` |
| **Node.js Toolchain** | [`package.json`](file:///package.json) | [`package-lock.json`](file:///package-lock.json) | `npm ci` or `npm install` |

---

## 🚀 Installation Workflows

### Method 1: Standard Pip (Recommended)

#### Windows (PowerShell)
```powershell
# Step 1: Navigate to repository
cd "c:\Users\DELL\OneDrive\Desktop\learning system"

# Step 2: Create virtual environment
python -m venv venv

# Step 3: Activate virtual environment
.\venv\Scripts\Activate.ps1

# Step 4: Install dependencies from manifest or lockfile
pip install --upgrade pip
pip install -r requirements.txt
# (Optional: to install exact frozen dependencies, use: pip install -r requirements.lock)

# Step 5: Verify installation
python -m pytest tests/ -v
```

#### macOS & Linux (Bash / Zsh)
```bash
# Step 1: Navigate to repository
cd "learning system"

# Step 2: Create virtual environment
python3 -m venv venv

# Step 3: Activate virtual environment
source venv/bin/activate

# Step 4: Install dependencies
pip install --upgrade pip
pip install -r requirements.txt

# Step 5: Verify installation
python -m pytest tests/ -v
```

---

### Method 2: Poetry Installation

```bash
# Install exact locked dependencies using poetry.lock
poetry install

# Run the test suite within poetry environment
poetry run pytest tests/ -v

# Start the application server
poetry run python manage.py runserver
```

---

### Method 3: Pipenv Installation

```bash
# Install exact locked dependencies using Pipfile.lock
pipenv sync

# Alternatively install from Pipfile
pipenv install

# Launch shell
pipenv shell
```

---

### Method 4: Node.js Frontend Assets (Optional)

Frontend assets (CSS build scripts, icons, chart visualizations) are fully bundled. If customizing frontend build tools:

```bash
# Install frontend dev dependencies from package-lock.json
npm ci

# Build CSS bundles
npm run build:css
```

---

## 📦 Required Core Dependencies

| Package | Version | Purpose |
| :--- | :--- | :--- |
| `Flask` | `3.1.3` | WSGI Web application framework and HTTP request dispatcher |
| `Flask-Login` | `0.6.3` | Session authentication and user management |
| `Flask-SQLAlchemy` | `3.1.1` | SQLAlchemy ORM integration for Flask |
| `SQLAlchemy` | `2.0.52` | Enterprise database engine, connection pooling, and ORM |
| `ReportLab` | `5.0.1` | Vector-accurate PDF generation for accredited certificates |
| `Werkzeug` | `3.1.8` | Cryptographic password hashing (PBKDF2) and WSGI utilities |
| `Jinja2` | `3.1.6` | Modern template engine for responsive HTML interfaces |
| `pydantic` | `2.13.4` | Data validation, type enforcement, and payload schemas |
| `pytest` | `9.1.1` | Automated test runner for unit, integration, and E2E tests |
| `dulwich` | `1.2.14` | Pure-Python Git repository manager and VCS automation |

---

## 🛠️ Verification Checklist

Run these commands to confirm complete system readiness:

```bash
# 1. Run automated test suite (100% pass)
python manage.py test

# 2. Verify code metrics and LOC
python manage.py loc

# 3. Seed database with institutional curriculum and roles
python manage.py seed

# 4. Start local development server
python manage.py runserver 5000
```
