Additional files for the proxy. Reduces the size of the main litellm package.

This package ships the proxy’s PostgreSQL migrations and the PyO3 extension that applies them using the shared Rust migration engine. The extension uses the libpq library loaded by psycopg. The default Python installation includes libpq, and the FIPS image uses its system libpq.

To install, run:

```bash
uv add litellm-proxy-extras
```
OR 

```bash
uv tool install 'litellm[proxy]' # installs litellm-proxy-extras and other proxy dependencies
```

To use the migrations, run:

```bash
litellm --use_prisma_migrate
```
