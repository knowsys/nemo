# nemo-physical

The storage and query layer of the Nemo rule engine: in-memory tables and the operations on them.

Values are stored inline where they fit and in a dictionary otherwise. Tables are immutable
columnar tries, kept by a table manager in the column orders that the computations need. Joins,
filters and the other operations are described as operation plans and run against the table
manager, in parallel when the work is large enough.

The interface is designed for [nemo](../nemo/README.md). To use Nemo as a library, depend on
`nemo` instead.
