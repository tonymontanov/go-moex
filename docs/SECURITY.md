# Security: go-moex

- FIX session and SIMBA credentials come from environment variables or operator-provided configuration; never hard-code them, log them or copy them into fixtures.
- Use local fixtures; never contact live MOEX services from routine tests. Live order entry and market data require broker/exchange-issued credentials and colocation, and require explicit authorization.
- A fixture verifies the implemented contract for those inputs; it cannot establish live exchange connectivity or colocation latency.
- Keep secrets, private paths, internal project references and account data out of public files, fixtures, logs and reports. Publication, tagging, committing and pushing require explicit authorization for that action.
- Report suspected leaks or vulnerabilities to the repository operator; do not disclose them outside the private workspace.
