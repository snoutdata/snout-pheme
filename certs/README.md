# Certificates Pheme ships with

`amazon-rds-global-bundle.pem`: the authorities that sign the certificates of Amazon RDS and Aurora, as Amazon publishes
them, unchanged. Pheme trusts them, beside the public authorities, for a source whose host is under `rds.amazonaws.com`, and
for no other host (`src/connect/authority.rs`). They are built into the program: nothing is fetched while it runs.

| | |
|---|---|
| From | `https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem` |
| Amazon's date (`last-modified`) | 2026-10-14 |
| Taken on | 2026-12-25 |
| SHA-256 | `90a6f1a7978a1b1b096dca6c57511ca48d3b8cf052f8e704baf358f34ea2f21b` |
| Holds | 114 root certificates, three a region; the first ends in 2061 |

A new AWS region, or a new generation of Amazon's authorities, needs the file taken again: replace it, then the date and the
SHA-256 here and in the test beside `authority.rs`, which reads the file and stops on any difference.
