"""Read-only inventory connector for AI apps (Muse, Claude and other MCP clients).

Design, limits and the reasons for each rule: ``docs/connector/DESIGN.md``. The HTTP entry is
``backend/routes/mcp_api.py``; it answers like any unknown page until ``CONNECTOR_TOKENS`` is set.

Rules every module here keeps:

* **One door for output.** ``public_fields`` is the only code that turns a card or a row into a response,
  field by field. Nothing is passed through whole.
* **Read-only.** No module here writes to a database, a file or a network service, and there is no write tool.
  (Reading a cold area through the grid-card store makes that store refresh its own cache, as for any site request.)
  Nothing imports the scan loop store, the auth packages or the users database (a test pins that).
* **Dealer text is untrusted.** Every string is clipped and cleaned by ``sanitize`` before it leaves.
"""
