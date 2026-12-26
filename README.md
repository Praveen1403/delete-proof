# Delete Proof

[![Tests](https://github.com/Praveen1403/delete-proof/actions/workflows/test.yml/badge.svg)](https://github.com/Praveen1403/delete-proof/actions/workflows/test.yml)

**Erase one person from Postgres, Kafka, Iceberg and Qdrant, then read the raw files on disk to check that they are gone.**

Deleting a customer from a database does not delete the customer. Copies stay behind in Kafka, in old lakehouse files and in the index an AI assistant searches. This tool cleans up all four places and writes a report of what it found.

Everything runs on your own machine, with made-up people and only open-source software.

> Technical evidence, not legal advice. This does not make anyone compliant with GDPR, DPDP or any other law.

## Results

One erase of one of the 200 made-up customers, run on 2026-12-25 from a clean clone:

| | Before | After |
|---|---|---|
| **"What did Juniper Dummett contact support about?"** | names four of their problems, with ticket numbers | "I don't know" |
| Postgres files with their details | 5, plus the write-ahead log | 0 |
| Kafka files | 2 | 0 |
| Iceberg files | 3 | 0 |
| Qdrant files | 4 | 0 |

- 7 tickets were deleted. One ticket from another customer mentioned this person by name; only the name was replaced, with `[redacted]`.
- It took 3 minutes, mostly waiting for Kafka to compact its topics.
- The full report is in [results/erase-example.md](results/erase-example.md). It names nobody: people appear only as a keyed hash.

**Everyone else's questions still score the same.** The assistant has 40 fixed questions. After the erase, the one about this customer gets "I don't know", and the other 39 score exactly as before. (Two of those got "I don't know" from the start: searching by customer number works badly.) Scores: [before](reports/baseline.json), [after](results/eval-after.json).

**A second tool agrees.** [afterimage](https://github.com/Faridkosarifard/afterimage) 0.1.0 checks Iceberg on its own. It reports `clean` for the erased customer and finds a customer who was not erased.

**Stopping it is safe.** A test stops the erase at 13 different points, reruns it each time, and still ends with the same clean result. Ctrl-C, a killed container and a stopped consumer were also tried by hand.

## Why a normal delete is not enough

This is what was still on disk, and what the tool does about it:

| Store | What survives a delete | What clears it |
|---|---|---|
| Postgres | dead rows, samples of real values in the planner statistics, the write-ahead log | rewrite the tables and statistics, move to a new log file and let Postgres delete the old one |
| Kafka | old messages, and the delete marker, which has the customer number as its key | compaction, helped along with harmless updates, because Kafka never compacts the file it is writing to |
| Iceberg | old snapshots, orphan files, and manifests that list the smallest and largest value of files that are gone | rewrite manifests, expire snapshots, remove orphan files, then make the object store free the space |
| Qdrant | points are only marked as deleted, and the write log keeps their text | copy the live points to a new collection, switch to it and drop the old one |

Three unexpected findings:

- **Qdrant's own clean-up is not enough.** It rebuilds segments, but the write log keeps the text of deleted points until 32 MB of newer writes replace it.
- **Postgres can write the person back into a new log.** While a tool like Debezium is connected, Postgres keeps old statistics rows. The next statistics update then copies them into the fresh log. The tool has to do this step twice.
- **Cleaning Iceberg while something writes to it can break the table.** With no waiting time, "remove orphan files" also removes files that are about to be committed. So the pipeline and the clean-up take turns, using a lock.

## Requirements

- Docker with 8 GB of memory. The images take about 8 GB on disk
- [Ollama](https://ollama.com). The two models take about 10 GB on disk
- [uv](https://docs.astral.sh/uv/getting-started/installation/)
- `make`

| System | Status |
|---|---|
| macOS | Developed and tested here (Apple M5, 24 GB) |
| Linux | Tested on Ubuntu 24.04 (ARM), in a container with its own Docker Engine, but with Ollama running on the Mac. On x86, only the fast tests run (on every push). Needs [one Ollama setting](#ollama-on-linux) |
| Windows | Not tested. Use [WSL 2](https://learn.microsoft.com/windows/wsl/install) and clone the project into its own file system, not under `/mnt/c` |

## Quick start

On Linux, first change [one Ollama setting](#ollama-on-linux). Run every command from the project folder.

```sh
ollama pull qwen3:14b
ollama pull nomic-embed-text
make up
make load
make check
make demo
```

`make check` waits until all 200 customers and 1,000 tickets have arrived everywhere, and ends with `PASS`. `make demo` asks about a customer, erases them and asks again. It ends like this:

```
complete. Saved reports/erase-cb88e3a3c541.json and .md
...
I don't know
sources: none
```

Then `make down` stops everything, and `make reset` also deletes the data.

| Command | Does |
|---|---|
| `make ask Q="..."` | asks the assistant |
| `make scan ID=CUST-0018` | shows every file that holds this customer. Changes nothing |
| `make erase ID=CUST-0018` | the same, plus what an erase would do. Changes nothing |
| `make erase ID=CUST-0018 CONFIRM=1` | erases them for good |
| `make eval` | the 40 questions, about 5 minutes. Fails if an erased person is still answered, or if anyone else's answers score differently from the published baseline. Only 20 of the 200 customers have a question about them; CUST-0018 has none |
| `make crosscheck ID=CUST-0018` | asks afterimage |
| `make test` | the fast tests, without Docker |
| `make test-live` | hides six people in the stores, one of them in an old snapshot and one in an orphan file, and checks that the scan finds all six |
| `make test-erase ID=CUST-0018` | the stop-and-rerun test, with a very long ticket, a name cut by a line break, and a delete that the pipeline lost. Erases this customer. About 8 minutes |

### Ollama on Linux

With Docker Engine on Linux, Ollama must listen on Docker's own address, or the containers can't reach it. These steps follow the Ollama documentation but have not been tried on a Linux computer.

Find the address, usually `172.17.0.1`:

```sh
docker network inspect bridge -f '{{(index .IPAM.Config 0).Gateway}}'
```

Run `sudo systemctl edit ollama.service`, add these lines with your address, then run `sudo systemctl restart ollama`:

```ini
[Service]
Environment="OLLAMA_HOST=172.17.0.1:11434"
```

The `ollama` command needs the same address: `export OLLAMA_HOST=172.17.0.1:11434`. Don't use `0.0.0.0`: it opens Ollama to your whole network. A firewall on your computer may also need to let the containers in.

## How it works

```
Postgres -> Debezium -> Kafka -> consumer -+-> Iceberg (history)
                                           +-> Qdrant  (ticket text) -> assistant

erase: delete in Postgres -> wait for the pipeline -> clean each store -> scan the raw files -> report
```

The scan does not ask the stores; it reads their files and decodes the formats that hide text (LZ4, Postgres compression, Parquet, Avro, SeaweedFS volumes). It looks for the customer number, name, email and phone. Each place gets one verdict:

- `gone`: read, nothing there. Long compressed texts are decoded for the Postgres tables of this project, not for other tables you add outside its `public` schema.
- `found`: still there.
- `expires`: the Postgres log. It is never called `gone`, because long values are cut up in it and a miss proves nothing. Postgres deletes it once it has moved on; there is no fixed date. If the person is seen in it, the erase is not complete.
- `unknown`: could not be read in full. An erase with an `unknown` is `incomplete`. In `make scan` it is normal once rows have been updated: Postgres leaves half-overwritten bytes behind, and an erase rewrites those files first.

After the first delete, no store can say who the person was. So the four values are kept in a private Docker volume until the scan is clean, and then deleted. If you never finish an erase, that file stays.

## Limits

- **Only these four stores.** Not backups, not other log files, not copies someone exported, and not disk blocks that a deleted file used to occupy.
- **Only exact values,** in any case, with any spaces or line breaks between the words. Nicknames, typos and "the man from ticket 12" are not found.
- **It also matches inside longer words.** Erasing "Dan Reed" turns "Jordan Reedson" in someone's ticket into "Jor[redacted]son".
- **Plain English letters only.** A name such as Élodie can be stored in several ways, so the tool refuses to erase it instead of missing a copy.
- **Two customers who share a name, email or phone:** it refuses, because it can't tell whose mention is whose.
- **It rewrites whole tables** and copies the whole Qdrant collection for every person. That is fine for 1,000 tickets and too slow for a large system, which should erase people in batches. Postgres tables are locked meanwhile.
- **Iceberg loses its history.** Every old snapshot of the two tables is removed.
- **The scan is a moment in time.** Data written later can bring the person back.
- **A new ticket that names the person during the erase** can stop it after 15 minutes. Run it again and it is redacted too.
- **Laws have exceptions.** Real systems must sometimes keep records, such as invoices. This tool does not know about that.
- **The passwords and the report key in this repository are for local use only.** With a known key, anyone can guess a hash back to a person. Use your own secret key.

## Versions

Postgres 17.10, Debezium Server 3.8.0, Kafka 4.4.0, PyIceberg 0.12.0, Lakekeeper 0.15.3, SeaweedFS 4.59, Trino 484, Qdrant 1.21.0, Python 3.12, `qwen3:14b` and `nomic-embed-text` on Ollama.

## License

MIT, see [LICENSE](LICENSE). Not affiliated with any of the projects above.
