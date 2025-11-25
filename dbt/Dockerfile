FROM python:3.10-slim

WORKDIR /app

# Install dbt and postgres adapter
RUN pip install --upgrade pip && \
    pip install --no-cache-dir dbt-postgres psycopg2-binary

# Do NOT copy project files here (Windows will mount them)
CMD ["bash"]
