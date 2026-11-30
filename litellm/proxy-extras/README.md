Additional files for the proxy. Reduces the size of the main litellm package.

This package ships the proxy’s PostgreSQL migrations and the PyO3 extension that applies them using the shared Rust migration engine.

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
