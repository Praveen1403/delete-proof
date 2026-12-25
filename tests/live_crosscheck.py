"""Phase 5: ask another tool, afterimage, whether a person is still in Iceberg. `make crosscheck ID=...`

It compares whole columns, so it cannot see a name inside a ticket's text. Our own scan covers that.
"""

import sys

from afterimage import Identifier, ScanOptions, Subject, scan_table

from app import lake
from app.generate import generate
from app.scan import FIELDS


def main(customer):
    # from the generator: after an erase, the stores can no longer tell us who this was
    person = dict(zip(FIELDS, next(c for c in generate()[0] if c[0] == customer)))
    columns = {"customers": person, "tickets": {"customer_id": customer}}
    clean = True
    for name, table in lake.tables().items():
        subject = Subject([Identifier(c, v) for c, v in columns[name].items()])
        report = scan_table(table, subject, ScanOptions(object_versions=True))
        print(f"{name}: {report.verdict} {dict(report.summary)}")
        clean = clean and str(getattr(report.verdict, "value", report.verdict)) == "clean"
    sys.exit(0 if clean else 1)


if __name__ == "__main__":
    main(sys.argv[1])
