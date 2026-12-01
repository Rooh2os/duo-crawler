# File: yaml_configs_plain.py
"""
WHY THIS IS IN A .PY FILE:
The right-hand editor only opens recognized code extensions (.py, .html, .js) in raw
plain-text code mode, and falls back to a rich-text Markdown editor for .yml files
(which strips YAML spaces and turns '-' into Markdown bullet lists).

You can either:
  1. Copy-paste the raw YAML text directly from the strings below, OR
  2. Run `python yaml_configs_plain.py` to automatically write both
     `.github/workflows/docker-publish.yml` and `docker-compose.yml` with exact 2-space indentation.
"""

import os

# ==============================================================================
# 1. COPY THIS INTO: .github/workflows/docker-publish.yml
# ==============================================================================
GITHUB_ACTIONS_YAML = """# File: .github/workflows/docker-publish.yml
name: Build and Publish Docker Image

on:
  push:
    branches:
      - main
      - master
  workflow_dispatch:

permissions:
  contents: read
  packages: write

jobs:
  build-and-push:
    runs-on: ubuntu-latest
    steps:
      - name: Checkout repository
        uses: actions/checkout@v4

      - name: Set up QEMU
        uses: docker/setup-qemu-action@v3

      - name: Set up Docker Buildx
        uses: docker/setup-buildx-action@v3

      - name: Log in to GitHub Container Registry
        uses: docker/login-action@v3
        with:
          registry: ghcr.io
          username: ${{ github.actor }}
          password: ${{ secrets.GITHUB_TOKEN }}

      - name: Extract Docker metadata
        id: meta
        uses: docker/metadata-action@v5
        with:
          images: ghcr.io/${{ github.repository }}
          tags: type=raw,value=latest

      - name: Build and push Docker image
        uses: docker/build-push-action@v6
        with:
          context: .
          platforms: linux/amd64,linux/arm64
          push: true
          tags: ${{ steps.meta.outputs.tags }}
          labels: ${{ steps.meta.outputs.labels }}
"""


# ==============================================================================
# 2. COPY THIS INTO: docker-compose.yml
#    (Replace <your-github-username>/<your-repo-name> in lowercase)
# ==============================================================================
DOCKER_COMPOSE_YAML = """# File: docker-compose.yml
services:
  duo-crawler:
    image: ghcr.io/<your-github-username>/<your-repo-name>:latest
    container_name: duo-crawler
    restart: unless-stopped
    ports:
      - "8000:8000"
    volumes:
      - ./data:/data
    environment:
      - DUO_DATA_DIR=/data
      - DUO_HOST=0.0.0.0
      - DUO_PORT=8000
"""


if __name__ == "__main__":
    os.makedirs(".github/workflows", exist_ok=True)
    with open(".github/workflows/docker-publish.yml", "w", encoding="utf-8", newline="\n") as f:
        f.write(GITHUB_ACTIONS_YAML.lstrip())
    print("Wrote .github/workflows/docker-publish.yml with exact 2-space YAML indentation.")

    with open("docker-compose.yml", "w", encoding="utf-8", newline="\n") as f:
        f.write(DOCKER_COMPOSE_YAML.lstrip())
    print("Wrote docker-compose.yml with exact 2-space YAML indentation.")