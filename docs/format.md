# FTR profile

FTR stores tagged CBOR chunks in an indefinite array under tag 55799. Info comes first. Dictionary and directory chunks declare identifiers before dependent chunks. Transactions are grouped by stream. Each block gives an inclusive time range that contains its transactions.

Reader queries use the declared stream and time range to select chunks, so a filter relies on valid headers. After validating a complete transaction block, the reader uses the bounds of its rows for later queries. Info reports the aggregate bounds declared in the file. An unfiltered transaction iterator and the relation iterator together visit all deferred payloads. The reader validates the contents of visited blocks and preserves file order.

Window queries can reuse rows from a small transaction block after a full validation. The reader reserves up to four slots of 512 KiB for the rows and attributes. A block that exceeds a slot is read without reuse until its slot is replaced.

The supported chunk pairs are dictionary 8/9, directory 10/11, transactions 12/13 and relations 14/15. Odd tags use raw LZ4 with a declared uncompressed length. The reader accepts the direct or byte-wrapped Info array, sparse dictionary IDs, and legacy relation triples. Byte strings and dictionary text strings have definite lengths. The reader preserves unsigned 64-bit values, both CBOR boolean forms used by producers, and half, single and double precision floats.

The reader accepts up to 64 MiB per raw chunk. The encoded LZ4 limit is the compression bound for that size. The combined stream and generator limit is 1,048,576 entries. The index accepts 2,097,152 transaction and relation chunks in total. A transaction can have up to 262,144 attributes. An application can bound its result storage by consuming iterators without accumulating results.

The writer stays within these limits. It reserves one index entry for each open transaction and uses a shared 256 KiB buffer budget for completed transactions and relations. A record above this budget can occupy its own chunk within the raw chunk limit. Each transaction block contains one stream. Finishing writes the last chunks, the container break, and flushes the output.

The reader loads the full dictionary when it opens a file. The writer keeps all unique strings after it writes a dictionary chunk. Memory use grows with the number and size of the entries. Large dictionaries can exhaust available memory. Each encoded entry must fit in one raw chunk.
