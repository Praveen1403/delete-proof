"""Split ticket text into chunks and keep Qdrant in step with the tickets table."""

import uuid

import ollama
from qdrant_client import QdrantClient, models

from app import config


def split(text, size=120, overlap=20):
    """Chunks of at most `size` words, each repeating the last `overlap` words of the one before."""
    words = text.split()
    return [" ".join(words[i:i + size]) for i in range(0, max(len(words) - overlap, 1), size - overlap)]


def _create(qdrant):
    name = f"{config.COLLECTION}-{uuid.uuid4().hex[:8]}"
    qdrant.create_collection(name, vectors_config=models.VectorParams(
        size=config.EMBED_DIM, distance=models.Distance.COSINE))
    qdrant.create_payload_index(name, "ticket_id", models.PayloadSchemaType.INTEGER)
    return name


def _point_alias(qdrant, name):
    qdrant.update_collection_aliases([models.CreateAliasOperation(
        create_alias=models.CreateAlias(collection_name=name, alias_name=config.COLLECTION))])


def client():
    qdrant = QdrantClient(url=config.QDRANT_URL, timeout=60)
    if not qdrant.collection_exists(config.COLLECTION):
        _point_alias(qdrant, _create(qdrant))
    return qdrant


def rebuild(qdrant):
    """Copy the live points to a new collection and drop the old ones, with their segments and write log.

    Qdrant only marks points as deleted, and its write log keeps their text. Nothing else clears that log.
    """
    new, offset = _create(qdrant), None
    while True:
        points, offset = qdrant.scroll(config.COLLECTION, limit=256, offset=offset, with_payload=True, with_vectors=True)
        if points:
            qdrant.upsert(new, [models.PointStruct(id=p.id, vector=p.vector, payload=p.payload) for p in points],
                          wait=True)
        if offset is None:
            break
    if qdrant.count(new).count != qdrant.count(config.COLLECTION).count:
        raise RuntimeError("the Qdrant copy is not complete")
    _point_alias(qdrant, new)
    for c in qdrant.get_collections().collections:  # also what a stopped rebuild left behind
        if c.name.startswith(f"{config.COLLECTION}-") and c.name != new:
            qdrant.delete_collection(c.name)


def apply(qdrant, upserts, delete_ids):
    """Replace the chunks of changed tickets and drop those of deleted ones."""
    stale = [r["id"] for r in upserts] + list(delete_ids)
    if not stale:
        return
    # delete first: an edited ticket may now have fewer chunks
    qdrant.delete(config.COLLECTION, models.FilterSelector(filter=models.Filter(must=[
        models.FieldCondition(key="ticket_id", match=models.MatchAny(any=stale))])), wait=True)
    chunks = [(r, n, text) for r in upserts
              for n, text in enumerate(split(f"{r['subject']}\n{r['body']}"))]
    for i in range(0, len(chunks), 64):
        batch = chunks[i:i + 64]
        # nomic-embed-text expects a task prefix; queries must use "search_query: "
        vectors = ollama.embed(model=config.EMBED_MODEL,
                               input=[f"search_document: {t}" for _, _, t in batch]).embeddings
        qdrant.upsert(config.COLLECTION, [
            models.PointStruct(id=str(uuid.uuid5(uuid.NAMESPACE_OID, f"{r['id']}:{n}")), vector=v,
                               payload={"ticket_id": r["id"], "customer_id": r["customer_id"], "text": t})
            for (r, n, t), v in zip(batch, vectors)], wait=True)
