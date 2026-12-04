FROM python:3.12-slim

WORKDIR /app

# Install dependencies first so Docker can cache this layer
COPY pyproject.toml ./
COPY src ./src
COPY schemas ./schemas
RUN pip install --no-cache-dir -e .

# Run as a normal user, not root
RUN useradd --create-home streamguard
USER streamguard

CMD ["streamguard", "consume"]
