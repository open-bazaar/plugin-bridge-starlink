# Bazaar Compute Starlink Plugin

Connects a Bazaar Compute Node (`bcn`) to a Bazaar Compute server over HTTPS, forwarding remote calls and reporting audit events.

## Install

```sh
bcn plugin install open-bazaar/plugin-bridge-starlink
```

## Configure

Add a `[starlink]` section to your node's `config.toml`:

```toml
[starlink]
kind = "starlink"
server = "https://your-bazaar-server.example.com"
token_env = "STARLINK_TOKEN"
```

| Option   | Description                                                             |
| -------- | ----------------------------------------------------------------------- |
| `server` | Base URL of the Bazaar Compute server.                                  |
| `token`  | Computer token issued by the server (or set `token_env` to an env var). |

Run `bcn plugin show starlink` to inspect all options and required permissions.
