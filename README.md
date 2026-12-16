# uptime

[![CI](https://github.com/maragudk/uptime/actions/workflows/ci.yml/badge.svg)](https://github.com/maragudk/uptime/actions/workflows/ci.yml)
[![CD](https://github.com/maragudk/uptime/actions/workflows/cd.yml/badge.svg)](https://github.com/maragudk/uptime/actions/workflows/cd.yml)

_uptime_ is a tiny uptime monitor. It calls URLs once a minute, receives calls from things that should call it regularly, and emails through [Lettermint](https://lettermint.co) when either goes down or comes back. Its state lives in [s4ql](https://www.maragu.dev/s4ql) on S3, and its checks are managed over MCP.

Made with ✨sparkles✨ by [maragu](https://www.maragu.dev/): independent software consulting for cloud-native Go apps & AI engineering.

[Contact me at markus@maragu.dk](mailto:markus@maragu.dk) for consulting work, or perhaps an invoice to support this project?
