## Summary

<!-- Briefly describe what this PR changes and why. -->

## Related Issues / Normative Spec IDs

<!-- Reference related issues (e.g., Closes #123) or normative spec sections (MIG-01, MIG-02, MIG-03, MIG-04). -->

## Checklist

- [ ] New `.go`, `.sh`, and `.py` files include `SPDX-License-Identifier: MIT` in the first 5 lines
- [ ] Passes `make build`, `make vet`, and `make test` (`go test -race -v ./...`)
- [ ] Passes Lean 4 formal verification (`make test-formal` with zero `sorry`) if key mapping, replay, or digest logic changed
- [ ] Passes Docker runtime smoke check (`make docker-test`)
- [ ] Preserves SQL identifier quoting (`pgx.Identifier`), read-only source behavior, and shadow graph isolation
- [ ] Bilingual documentation (`README.md`, `README.ja.md`, `docs/*_en.md`, `docs/*_ja.md`) updated if user-facing behavior changed
