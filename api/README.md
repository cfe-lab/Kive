# py-kive-api
A front end Python client for interfacing with Kive's RESTful API.

##### Requirements
The only requirement is Python 2.7.x and the `requests` module (`pip install requests`).

## Server version

Send an unauthenticated `GET /api/version/` request to identify the running
Kive server. The response is a JSON object:

```json
{
  "version": "0.17",
  "commit": "af8e85e550649adf0cef3eaf050786d3526b8d73"
}
```

The server discovers this information once when Django loads its settings,
not on every request. For a tagged release, `version` is the release tag
without its leading `v`. For a development checkout, it is the Git describe
string without the leading `v` (for example, `0.16.2-3-g123abcd`).
If no reachable release tag is available, `version` is null. If Git or
the checkout metadata is unavailable, both fields are null. The commit
identifies HEAD at startup; it does not identify uncommitted changes.
Restart the server after changing the deployed source. Responses are not
cacheable. No database or login is required. Older Kive releases may not
provide this endpoint.
