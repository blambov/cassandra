<!---
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at
 
     http://www.apache.org/licenses/LICENSE-2.0
 
 Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
 WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 See the License for the specific language governing permissions and
 limitations under the License.
-->

# On-disk trie design

The on-disk representation of a trie is an immutable file that is constructed by `OnDiskTrieWriter` and read as `OnDiskTrie`. 
It implements the full trie/cursor functionality and relies on several features for efficiency:
- Multiple node types, delta encoding for pointers and variable pointer sizes.
- Node code bytes that include sizing and length for some node types and that are sometimes implicit.
- Implicit pointer value for the first child of a node.
- Bottom-to-top and back-to-front construction.
- A choice of layouts: nodes can be written as soon as they are complete, which is the fastest way to serialize a 
  trie, or be packed into the pages of the file, which minimizes the number of pages that reading a path through the 
  trie has to touch.
- Content that can be encoded against the content above it in the trie.
<!-- to add metadata storage -->

The sections below will describe an on-disk trie's layout in detail, discuss the rationale behind the features above,
and detail the process of constructing a trie from a cursor, as well as the implementation of range and deletion-aware
tries.

## Layout

An on-disk trie is laid out as a sequence of nodes, where each node contains some data and ends in a "node code". The
last node written is the root of the trie; when the trie fills the file, it is placed immediately before the end of the
file. `OnDiskTrieWriter.write` returns the root's position, which is what a reader is opened with. An empty trie writes
nothing, and its root is reported as 0, which the readers take as the empty trie (no node can end at position 0).

`<node_0 data><node_0 code> <node_1 data><node_1 code> ... <root data><root code>`

When nodes are packed into pages, runs of padding can separate them; no pointer leads into padding.

The node code determines the type of node, and it also includes bits that specify length, features and/or bytes per
pointer. The seven node types we currently use are detailed below.

The trie is meant to be read in reverse; constructing on-disk tries in this way greatly simplifies the construction
process. The position of a node is thus given by the file position immediately following it. For example, the
root's position is exactly the end of the file. The first byte, read in reverse from that position, gives us the node
code, and the rest of the node's data precedes it.

Children are always written before their parents, thus every pointer in the trie points backwards and is encoded as a
delta that is subtracted from the position at the start of the current node's data. This includes the deletion branch
pointer of a deletion-aware trie (see the generic content nodes below). We use a variable number of bytes per pointer
(encoded in the node code, or for a deletion branch pointer in the slot's length) to store this delta. The first child
of a node is normally written last, thus it immediately precedes the parent's data -- in other words its delta is
always 0 and does not need to be stored. (A trie can also be written with the last child of every node in this place;
the node descriptions below are for the normal order, and "Child order" gives what changes for the other.)

When the nodes are packed into pages, a parent can end up being placed away from its first child. In this case the
parent is immediately preceded by a relay node, which takes the first child's place and supplies its position.

### Leaf nodes (code `00nnnnnn`)

`<data (n bytes)> 00nnnnnn`

Leaf nodes are nodes that contain content and do not have further children. These are the most common nodes in every
trie.

A leaf node's code includes 6 bits of length. This determines the length `n` of the payload (between 0 and 63 bytes),
which is placed in the `n` bytes immediately before the code. The trie infrastructure does not itself interpret
the bytes of the content, instead relying on a pluggable deserializer.

This node type cannot handle leaves with content 64 bytes or longer. These are encoded using the generic content type.

The node code bits for a leaf node must be 0, because trie reads rely on the fact that the node code of a leaf node
is readable as a variable-length integer.

Example: `00 00 00 01 04` could encode a 32-bit integer payload with value 1.

### Chain nodes (code `01nnnnnn`)

`<transition n> <transition n-1> ... <transition 0> 01nnnnnn`

Chain nodes encode a sequence of nodes that each have a single child. The node code's 6 bits encode the length of the
sequence minus one, to encode 1 to 64 possible transitions.

The transitions are written in reverse order. Among the other advantages this has, it allows us to address positions
inside the chain (e.g. the state after only 1 of the transitions was taken) by supplying a combination of a node code
and data position.

Example: `43 42 41 42` encodes the transition `ABC ->` (equivalent to `A -> B -> C ->`)
If this example is placed on bytes 11-14 of a file, the pointer 15 points to the node; equivalently, the combination
`(code 42, pos 14)` also points to the same node, and we have the implicit positions `(code 41, pos 13)` describing the
`BC ->` transition and `(code 40, pos 12)` for the `C ->` one.

### Sparse nodes (code `1nnnnnbb`)

`<pointer n+1><pointer n>...<pointer 1> <transition n+1><transition n>...<transition 0> 1nnnnnbb`

A sparse node represents a node that between 2 and 25 children inclusive (encoded as `n = childCount - 2` for `n < 24`).
The transition characters are explicitly listed, as well as the pointers to the children, except the first child which
has an implicit 0 pointer. Each pointer as encoded as an unsigned integer of `b+1` bytes which specifies the distance
between the start of this node and the respective child. Each pointer is stored reversed.

Note that not all codes starting with 1 encode sparse nodes; values of `n` between 24 and 31 encode other node types.
If a child of a sparse node is more than `0xFFFFFFFF` bytes away (i.e. where the delta cannot fit in 4 bytes), a sparse
node cannot be used (a bitmap node will be used instead).

Example: `04 01 82 00 43 42 41 85` encodes a sparse node with 3 children (10000101 has n=1 and b=1). If it resides
(i.e. ends) on position `0x20E`, then the node specifies:
```
A -> 0x206
B -> 0x184
C -> 0x102
```
All pointer targets are calculated from the position to the left of the node (`0x20E - 8 = 0x206`). The first child has
an implicit 0 delta, the second has the delta `0x0082`, and the third -- `0x0104`.

### Bitmap nodes (code `11100bbb`)

`<pointer n-1><pointer n-2>...<pointer 1> <256-bit bitmap> 11100bbb`

A bitmap node is used to represent any node a sparse node cannot -- one with more than 25 children, or fewer whose
pointers need more than 4 bytes -- unless a dense node is no larger (see below). The child transitions are stored as
bits in the 32-byte bitmap (the respective bit is set for every child transition present in the node). Like everything
else, the bitmap is read back to front: the byte immediately before the node code holds the bits for transitions
`00`-`07`, lowest bit first, and the 32nd byte before the code those for `F8`-`FF`. Each pointer is encoded using `b+1`
bytes specifying the distance from the start of this node. As before, the first pointer is an implicit 0.

Example:
`... 80 03 01 89 22 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 07 FF FF FE 00 00 00 00 00 00
00 00 E2`
encodes a bitmap node that has transitions for the 26 capital letters A-Z (0x41-0x5A). The first child immediately
precedes this node (1 + 32 + 3x25 bytes before this node's position), the second is `0x002289` bytes further towards
the front of the file, the third -- `0x010380` bytes from the position of the first child. The rest are omitted
for brevity.

### Dense nodes (code `11101bbb`)

`<pointer 255><pointer 254>...<pointer 1><pointer 0> 11101bbb`

A dense node is a node where all 256 pointers are explicitly specified. If there is no child for a specific transition
value, we use a pointer with all bits set to 1, otherwise we store it reversed with `b+1` bytes as before.
The number of bytes per pointer is chosen so that the furthest child's delta is strictly less than the all-ones value.

Unlike the other node types, dense nodes do not have a child with an implicit 0 pointer, because the first child in
this definition always corresponds to the 00 transition, and a dense node may be missing a child for it.

A bitmap node is used when it is smaller than a dense node for the same children, i.e. when
`32 + (childCount - 1) * (b+1)` is less than the size of the dense node's 256 pointers, whose width can be a byte more
than the bitmap's. This can be the case even when there is a child for every transition, so a bitmap node can have
up to 256 children.

Example: `... 00 00 00 00 FF FF FF FF EB`
encodes a dense node that has 4 bytes per pointer, that has no child for 00 and whose 01 child immediately precedes the
node (1 + 256x4 bytes before this node's position). The other transitions are omitted from the example.

### Generic content nodes (code `11110dap`)

`<ascent content bytes><varint-encoded length> <descent content bytes><varint-encoded length> 11110dap`

The generic content nodes are used to store content when it is not suitable for a leaf node:
- when the node has ascent-side content
- when the node is a prefix (i.e. augments one of the node types with children)
- when the content cannot fit in 64 bytes

The generic content node has three flags specifying:
- ***d***escent-side content: if the flag is set, the node code is preceded by content which is to be presented on the
  descent path, with its length encoded as a variable-length unsigned integer. The length is Cassandra's unsigned vint
  written byte-reversed, so that its leading byte, which carries the length of the encoding, is the one next to what
  follows it and is read first. That gives 1 to 9 bytes; in the 9-byte form the leading byte is `FF` and the 8 bytes
  before it hold the full 64-bit value, reversed like the pointers.
- ***a***scent-side content: if the flag is set, the descent-side content (or the node code, if this is not present) is
  preceded by content which is to be presented on the ascent path, with its length.
- ***p***refix: if the flag is not set, the node has no children. If it is set, the node immediately preceding this node
  specifies its children. That node is of one of the types that list children (chain, sparse, bitmap or dense), or a
  relay to one (see below). It cannot be a leaf or another generic content node, which would give the node a second
  set of content; readers reject these as corrupt.

The exact meaning of descent and ascent path is determined by the specific trie type:
- Plain tries do not contain ascent-side data (unordered ones always present content on the descent path, and ordered
  ones present it on the ascent path when walked in reverse). They have at most one content per node, presented before
  the node's branch in forward walks (see "Stopping on the ascent path" in [Trie.md](Trie.md)), so only the
  descent-side slot is used. The readers of both kinds reject a node with ascent-side content as corrupt, and the
  writer, given the `UNORDERED` or `ORDERED` content style, rejects a trie that presents content after a branch, or
  that is not ordered as it says, with an `IllegalArgumentException`.
- Range tries may have both ascent- and descent-side content. When the trie is walked in the forward direction, the
  two are presented according to the name; when it is walked in reverse, the two are swapped.
- Deletion-aware tries do not have ascent-side data in their live path, but instead store pointers to deletion branches
  in the ascent-side slot. Like a child pointer, the pointer specifies the distance between the start of this node,
  which is where the ascent-side slot begins, and the root of the deletion branch. It is stored reversed in as few
  bytes as it needs, and the slot's length gives their number. A node with no children can have its deletion branch
  immediately before it; the delta is then 0 and takes no bytes, i.e. the slot is empty, with length 0. Deletion
  branches in turn are range tries and follow the range trie behaviour. Because the ascent-side slot is taken, the live
  data of a deletion-aware trie can only have descent-side content; the writer rejects a trie that presents live
  content on the return path.

Example: `40 40 02 01 02 01 F7` encodes the combination of a prefix node that adds ascent and descent-side content both
encoded as a single `02` byte (for example, this could be a row-level marker), and a single-transition chain for the
0x40 transition. In other words,
```
< -> content 02
@ -> ...
> -> content 02
```

Example: `34 12 02 07 01 F7` encodes a node of a deletion-aware trie with the live content `07` and children (given by
the node immediately preceding it), whose deletion branch's root is `0x1234` bytes before the start of this node.
Without children, the deletion branch would immediately precede the node, which would be encoded as `00 07 01 F6`.

A generic content node always has content in at least one of its slots. The code with the prefix flag alone is the
span node, and the one with no flag the scattered marker, both described below.

### Span nodes (code `11110001`)

`<distance> 11110001`

A span node says where the children of a node are when they were all written before the node and away from it (see
"Spans" below). It holds the distance between its own start and the start of the span of the children, as an unsigned
integer of 6 bytes, stored reversed like a pointer. It is written directly after the node that lists the children (or
after the relay to an only child whose transition is folded into its chain), before the node's content, and like a
relay it is not a node of the trie: readers note the span and go on to the node before it.

The span ends where the last of the children does. Everything in it belongs to the branches of the children, and
nothing of these branches is outside it. The alternate branch of the node, if it has one, counts as one of the children
here.

### Scattered markers (code `11110000`)

`11110000`

A scattered marker is one byte in the place of a span node. It says that the node which lists the children is not
the end of _one piece_ that has everything below the node and nothing else. What is below a node is one piece if the
branch of its closest child ends where the node that lists the children begins, the branch of every other child ends
where the branch of the child listed before it begins, and the same holds for every node in these branches, whose
alternate branches, where they have one, are pieces themselves and end where the branch of the last child begins: there
is then no relay, no span node, no marker and no padding in it. A node that has a span node, or a relay in the place of
its closest child, is thereby known not to end such a piece, and has no marker. Like a span node, the marker is not
a node of the trie.

The marker says nothing of the alternate branch of its own node, which can be seen to be directly before the children
from the distance to it.

All writers keep to this exactly: a node that has none of the three is the end of one piece, and one that has a
marker or a relay is not. A span node is recorded when the children of a node are placed; what is below such a node
is not treated as one piece by anything above it, also where the node ends up directly after its children. A reader
thus knows a piece without reading it (see "Copying stored branches" below).

### Relay nodes (code `11111bbb`)

`<pointer> 11111bbb`

A relay node stands in for a node that is placed elsewhere in the file. It holds only a pointer, encoded as an unsigned
integer of `b+1` bytes (stored reversed like all other pointers) which specifies the distance between the start of the
relay node and the node it stands for. A relay is not a node of the trie: it does not take part in any transition and 
is fully equivalent to its target, and readers follow it as soon as they see its code. The target is a node, not
another relay: nothing is gained by one relay leading to another, and readers reject it as corrupt.

Relays make it possible to rely on the implicit position of a node, i.e. on the first child of a chain, sparse or 
bitmap node and on the node augmented by a prefix node being placed immediately before it, even when a different 
placement is better or necessary. The page-aware construction below uses them to put a parent in a different page 
than its first child. Dense nodes store an explicit pointer for every child and never need one.

Example: `... 11 01 F9 03 62 61 80` ending at position `0x1235` is a sparse node with two children preceded by a 
relay with a two-byte pointer. The sparse node starts at `0x1231`, where it expects to find its first child `a`. This
is the position of the relay, which starts at `0x122E` and gives the child's actual position as 
`0x122E - 0x0111 = 0x111D`. The second child `b` is at `0x1231 - 0x03 = 0x122E`, immediately before the relay.

### Versioning

The format carries no in-band version. The format that contains a trie -- the messaging version of a message, the
commit-log version of a record -- determines how it is written, and every change to this format must be gated by a
change of that containing version. Relay nodes are only written by the page-aware construction; the node code 
`11111xxx` was reserved before they were introduced, so a reader built for the earlier layout rejects a trie that 
contains them as corrupt rather than misreading it. Span nodes and scattered markers have the codes of prefix nodes
without content, which no writer produced before them.

### Example

The
```
tr ->
  actor -> 01
  ee -> 02
  ie -> 03
```
example from `InMemoryTrie.md` encodes as
`03 01·65 40·02 01·65 40·01 01·72 6F 74 63 43·0B 07 69 65 61 84·72 74 41`.  
(The middle dots · are placed for clarity at the boundaries between nodes.)

The root of this trie is at position 24 and is a chain node with 2 transitions. It leads to a sparse node at position
21, which has 3 children. The first child (at position 15) is reached with "a", the second child (at position 8) -- 
with "e", and the third child (at position 4) -- with "i".

Each of these children contain a chain (respectively with 4, 1 and 1 transitions) and a leaf node (at positions 10, 6
and 2) with their respective payload.

### Child order

In the description above the first child of a node is the one closest to it: it is the child with the implicit
pointer in chain, sparse and bitmap nodes, and the transitions of a sparse node and the pointers of sparse, bitmap and
dense nodes list the children from the first to the last, going away from the node code. This is what a trie gets when
it is written from a reverse walk, where the first child of a node is the last one to be completed, and what the
page-aware construction always produces.

A trie can also have the last child of every node closest to it. This is the result of writing each node as soon as
it is completed when the trie is walked forward, e.g. because its source cannot be walked in reverse. Such a trie is
the mirror image of the above as far as the children are concerned: the last child has the implicit pointer, and the
lists go from the last child to the first. The transitions of a sparse node are thus in ascending order in the file,
the pointers of a bitmap node belong to the transitions of the bitmap from the highest downwards, and a dense node is
`<pointer 0><pointer 1>...<pointer 254><pointer 255> 11101bbb`, with the pointer for the FF transition next to the
node code. Only the nodes that do not list several children are the same in both orders.

The order applies to the whole trie, including its deletion branches, and is not recorded in it. Like the kind of
content that the trie holds, it must be given to the readers (`OnDiskCursor.ChildOrder`) by whatever stores the trie;
the serialized form of a partition update, for example, has a flag for it.

Written from a forward walk, the example above is
`01 01·72 6F 74 63 43·02 01·65 40·03 01·65 40·08 04 61 65 69 84·72 74 41`.
The sparse node is again at position 21, and its children are in the opposite order in the file: "i" (at position 15)
immediately precedes it, "e" is at position 11 (15 - 4) and "a" at position 7 (15 - 8).

## Features

### Node types

Using multiple node types is standard in modern trie/radix tree implementations, done to improve the space usage of the
structure, as well as the lookup performance which is often determined by the space usage because of caching. Our
choice of types is driven primarily by the size of the resulting entry in the file, but the choice also naturally
prefers types that are also more time efficient when the data becomes dense.

Generally, unlimited-length sparse nodes are sufficient to implement tries space-efficiently, but on skips (i.e. slices
/ point queries) they require binary search to find the child to descend to. Binary search is known to have poor branch
predictability and thus sparse nodes become inefficient when the number of children is large, and is often replaced 
with linear search for small numbers of children. This is one of the reasons we limit the number of children for 
which we choose the sparse type.

We further decide between the bitmap type (where a skip involves fixed-time bit-counting with no branching) and the 
dense type (where a skip is a direct index calculation) based on the size of the serialization on disk.

Single-child nodes are grouped into child nodes for two reasons:
- to save space by using a single node code for multiple transitions,
- to naturally support the `advanceMultiple` operation of trie cursors.

Finally, while we could store all content with the generic content type, the leaves of a trie are the most numerous
nodes and thus the one-byte saving we achieve by having a dedicated leaf type has a significant effect on the size of
the resulting files.

### Reverse file layout

One of the objectives of the file format was to write the serialization quickly and easily, with limited 
intermediate state that needs to be maintained. To achieve this, we write nodes in the order in which they are 
completed. Because we perform construction from a trie cursor, this is done by walking the trie in depth-first order
and thus the nodes we complete first are leaves. By the time we complete a parent node, all its children are already 
written, and we can immediately write the parent as well.

This achieves a kind of reversed structure of the file, where the root comes somewhat unexpectedly at the end. We do 
two further simple tricks to embrace this layout:
- placing the node code as the last byte of the node's serialization in the file and using the position after the 
  serialization as the node pointer,
- walking the trie in reverse order, so that the first child is placed closest to its parent.

If we were to reverse the file bytes, it would look very natural: the root is at the beginning, its first child 
immediately after, and so on. However, we don't need to physically do the reversal as we can interpret it just as 
easily when it is left as is.

### Sized delta-encoded pointers and implicit first child

As an immediate consequence of the reverse file layout, we have that the first child of a node immediately precedes it.
Similarly, all children of a node are placed as close as possible to it, and since most nodes in a trie
are at its lowest levels, closest to the leaves, most children and parents are placed very close together.

It thus makes a lot of sense to store pointers in the trie as deltas from the position of the parent, as these deltas
are going to be very small for most nodes in the trie. To make the deltas as small as possible, we take them from the
file position immediately before the parent's serialization to the child pointer, i.e. the file position immediately
after the child's serialization. This naturally maps the first child pointer to the delta 0, which we can now omit 
from the serialization of the parent.

This is especially helpful for the chain and prefix type, which do not need to store a pointer at all, but also 
reduces the size of the sparse and bitmap node types.

We can't use variable-sized integers to store pointers, because we want to be able to read a specific pointer 
without decoding the ones that precede it. Instead, we select a number of bytes to use for each node based on the 
furthest child's position and store it as part of the node code.

## Construction

On-disk trie construction is done by `OnDiskBaseTrieWriter` and its subclasses, `OnDiskTrieWriter` for plain and range
tries and `OnDiskDeletionAwareTrieWriter` for deletion-aware ones. The procedure is the classic incremental trie
construction mechanism, with a couple of quirks.

The trie is walked depth-first, usually in reverse, maintaining the path we took, as well as write-time representations
of the information we have collected for nodes on the current path. Once we enter a node, we walk its deletion branch 
(if this is a deletion-aware trie and there is one) and save it in this representation together with the node's
content. We then walk its children recursively. This gives us a reference for each child. If the recursion stops on 
the ascent path, we store the ascent-side content as well. When we ascend back to a smaller depth, the node's 
information is fully collected.

What happens to a node whose information is complete is decided by an `OnDiskNodeWriter`, which the trie writer is 
given when it is created. The trie writer hands every completed node to the node writer together with the chain of 
single-child transitions that leads to it from its parent, i.e. from the closest shallower node on the path or from 
the depth the walk has ascended to, whichever is deeper (the trie writer creates the parent if the path has no node at 
that depth). It then asks the node writer to attach the completed node to that parent as a child, giving it the 
transition that leaves the parent. The node writer is the only component that writes to the file, and it alone 
determines the order and placement of the nodes; the encoding of the nodes is the same regardless of the node writer 
in use, and all resulting files are read by the same code. There are two implementations, selected by 
`OnDiskNodeWriter.Type`:
- `OnDiskNodeWriterImmediate` writes each node at the time it is completed. This is described first below.
- `OnDiskNodeWriterPageAware` holds on to completed nodes to arrange them in the pages of the file. This is described 
  in the next section.

A deletion branch is a trie of its own, with a different type of content, and is walked by a trie writer of its own 
when the walk of the main trie reaches the node it belongs to. Its placement in the file, however, is part of the 
layout of the main trie. The node writer for the deletion branches is thus created by the main node writer as a 
_nested_ one, and a deletion branch whose walk has completed is attached to its node in the main trie in the same way 
as a completed child. The pointer to its root is stored in the node when the node is written.

A source that can only be walked in order (a `BasicDeletionAwareTrie`) presents its deletions together with the live
content, and only marks the nodes that deletion branches belong to. Its deletion branches cannot be walked ahead of the
children of their nodes. Instead, every step of the walk under such a node is given to both trie writers, which
completes the nodes of the deletion branch interleaved with the descendants of the node, and the branch is attached to
its node when the walk leaves it. The node writer is told when a deletion branch is written this way.

### Immediate construction

If the collected node has no children, but has content, we write a leaf or non-prefix generic content node (using the
configured serializer for the content). Otherwise, we use the number of children, as well as their pointers (for 
sizing), to decide on the type of child-carrying node to use. We write this to the file, using the current file position
as a base for the deltas we construct for the child pointers. If a prefix node is needed to augment this 
with content, we write one to the file as well. If the ascent that completed the node takes us beyond the immediate 
parent level, we create a chain node with the remaining transitions taken to reach this node's level from the 
closest parent's. If no parent exists, or its depth is smaller than the ascent depth minus one, we create a new parent 
node.

Because chain and prefix nodes have their child/augmented node immediately before them in the file, the
writing method above gives us a valid layout. The file position after we have completed this writing is returned 
back to the parent as the child pointer.

The child that immediately precedes a node is the one that was completed last. This is the first child of the node if
the trie is walked in reverse. If it is walked forward, it is the last child, and the result is a trie with the other
order of children (see "Child order" above).

Note that it is possible to see nodes with no children and no content (e.g. as the result of intersection that matched
only up to some prefix of existing data). Such a node is not created, or not written: nothing is written for that
branch, and no child is recorded for it in the parent.

A deletion branch is written in the same way while it is walked, which places it before the children of its node when
it is walked ahead of them. When it is walked together with the descendants of its node, the nodes of the two would
alternate in the file and separate nodes from the children that must immediately precede them. The descendants of the
node are then collected in a buffer in memory, and are written out after the deletion branch when the walk leaves the
node.

For the example above, the construction proceeds like this:
- We descend along "trie", saving the bytes into the current path array.
- We create a `Node` object to collect the content "03" at depth 4.
- The cursor tells us to ascend to depth 3, character "e". As this is above depth 4, the last `Node` is now complete:
  - It has no children and small descend-side content, thus we can use a leaf. We serialize the content and write 
    the node code for content of one byte, yielding `03 01`.
  - The ascent depth is 3, which is lower than the node's. This means that we need to create a chain node with the 
    last one character of the path, resulting in `65 40`.
  - The current file position is 4, which the recursion returns.
- There is currently no node at depth 2 (the ascent depth minus one), thus we create one and map the "i" 
  transition to the pointer 4.
- We cut the path array to length 2 and then add "e".
- The cursor descends with one "e" to depth 4.
- We create a second `Node` to collect the content "02" at depth 4.
- The cursor tells us to ascend to depth 3 again, with the character "a". Taking the same steps as above, we write 
  `02 01 65 40` and return 8.
- We map the "e" transition to the resulting pointer 8 in the `Node` we already have at depth 2.
- We cut the path array to length 2 and then add "a".
- The cursor descends with "ctor" to depth 7.
- A new node is created to store the content "01".
- The cursor tells us to ascend to the exhausted state:
  - As this is above depth 7, we follow the steps above to write the leaf `01 01` and four-character chain `72 6F 74 
  63 43`, and to return 15.
  - We find another node below the ascend depth (at depth 2) and attach the resulting position 15 for the character 
    "a" in this parent node.
  - The ascent depth marks this node as complete, thus we must write it:
    - We calculate the deltas from the current file position (15) for the three child pointers: 11, 7 and 0.
    - The node has 3 children, and all of the deltas fit in one byte. We select a sparse node with n=1 and b=0.
    - We write the deltas in the order the children were written, skipping the implied 0 of the last: `0B 07`.
    - We write the transition bytes in the same order: `69 65 61`.
    - We write the node code: `84`.
    - There is no further parent, and the ascent depth (0 for an exhausted cursor) is lower than the node's, thus we 
      write the two character chain `72 74 41` and return the file position 24.
- The root of the trie is at the end of the file, at position 24.

### Page-aware construction

Files are read in pages, and the cost of a lookup in a trie that is not fully cached is determined by the number of
different pages that need to be fetched to follow a path from the root. The immediate construction pays no attention 
to this; while it keeps the lowest levels of the trie close together, it lets nodes and branches straddle page 
boundaries wherever they happen to fall. `OnDiskNodeWriterPageAware` produces a layout where a branch of the trie, 
i.e. a node together with everything below it, sits within a single page whenever it is small enough to fit in one. 
This is the same method as the one used for the trie indexes of the BTI sstable format (see `BtiFormat.md`), adapted 
to the features of this format.

To do this, the page-aware node writer does not write nodes when they are completed, but keeps them in memory, 
attached to their parents, for as long as the branch that they form is no bigger than a page. (As it has the children
of a node in memory when the node is completed, it always lists them starting with the first, whichever direction the
trie is walked in.) When a node is completed whose branch is larger than a page, the node writer _lays out_ its
children:
- It takes the child with the largest branch that still fits in the remainder of the current page, and writes that 
  branch as the immediate construction would: all buffered descendants first, in order, then the child itself.
- If none of the children fits, it pads the file to the next page boundary and continues with the largest child.
- This is repeated until all children are written.

The node itself remains in memory, now with the positions of its children, and will be written when its own parent 
is laid out, or as part of a branch which has become small enough to fit a page with it. In the resulting file the 
pages typically hold collections of sibling branches, and the upper levels of the trie end up in pages of their own.

A node whose children were laid out is no longer written immediately after its first child. When such a node is 
written, the node that lists its children is preceded by a relay with the position of the first child. (The decision 
is made by position: a relay is written whenever the first child does not end exactly where the node begins, which 
also covers the case of padding between the two.)

A node with only one child is normally written as a single-transition chain node, augmented by a prefix node if it 
has content or a deletion branch. If the child is still in memory when the parent is completed and itself begins with 
a chain, the page-aware node writer adds the transition to the child's chain instead, saving a byte and a step for the
readers. 

Note that the immediate construction does not do this _chain folding_. By the time it finds out that a node has no 
other children, the chain of the child is already written, including the node code that carries its length. It would
be possible if a child left the code of its leading chain for the parent to write, which would then be able to extend
the chain, but this is not worth the complication.

A node can also end up with a single child and nothing else, i.e. neither content nor a deletion branch. The writer of
the trie creates one when the source walks into a branch that turns out to hold no content (as an intersection does
along the boundaries of its set) after it has completed a sibling of that branch. Such a node is only a stretch of the
path to its child. If the child is still in memory, the page-aware node writer does not keep the node at all: it adds
the transitions that lead to the node and the one from the node to the child to the front of the child's chain, which
then takes the node's place. The result is what would be written if the empty branch were not there. Besides saving
space, this is necessary: if the transition were folded as above, the node would have nothing to write but a relay
whenever the child is written away from it, and a relay in front of the node's parent would then lead to that relay.
(When the child is already written, the node is a chain node for its transition, like in the immediate construction.)

A deletion branch is handled as one more child of the node it belongs to. It is kept in memory with the node for as 
long as the branch of the node, deletion branch included, fits a page, in which case it is written just before the 
node's other children; otherwise it is laid out together with them. As a result a deletion branch is placed in the 
same page as its node whenever the branch of the node, deletion branch included, fits in one, in which case reading a 
path through the node does not have to fetch another page for the deletions that apply to it. While a deletion branch 
is being walked it is treated like any other trie, i.e. its nodes are held in memory unless it grows bigger than a 
page, when its children are laid out as described above.

#### Sizes

To know whether a branch fits in a page, the node writer needs to know its size before writing it. This takes some 
care because the size of a pointer depends on the distance it needs to cover: while all distances inside a branch that 
is fully in memory are known in advance, the pointers to children and deletion branches that have already been written
grow as the file position advances. The size of a branch that has either is thus a function of the position at which 
it would be placed.

The node writer calculates sizes by performing the same steps as it would do to write, and stores them in the nodes 
together with the range of positions for which they remain valid, i.e. up to the closest position at which some pointer
in the branch would need an extra byte. The node type, pointer size and need for a relay are decided by the same 
code for both sizing and writing, which makes the calculated sizes exact. To know the size of a node's content, the
node writer serializes it at the time the node is completed, and keeps the serialized form until the node is written.

#### Exceptions

Some nodes cannot be placed inside a page, because they are bigger than one. This can be due to content that is 
larger than the page size, or (when pages are small) due to the number and size of pointers in the node. Such nodes 
are written as soon as their children are laid out, starting a new page if this reduces the number of page boundaries 
that the node crosses. Because a node is read by stepping backwards from its position, this requires file positions 
to be continuous across page boundaries, which is not the case for all types of file (e.g. encrypted ones); writing a 
node that is larger than a page to such a file fails.

When the walk of the trie completes, the part of the trie that remains in memory is the root node with the top of the 
trie, which must be written out for the root position to be known. To keep it in a single page, the file is padded if
necessary.

The writing and sizing of a branch are recursive, and the depth of a branch that fits in a page is only limited by
the page size. To make sure the recursion cannot exceed the stack, a branch whose depth of in-memory nodes exceeds a
fixed limit is also laid out, in the same way as if it had become bigger than a page.

What is taken from other tries without being walked is not always kept within a page: the pieces in a short span that is
copied, and the children that are made by merging what the tries have stored, can be in two pages (see "Copying stored
branches" and "Merging stored branches" below).

#### Spans

The children of a node that is laid out are written within one stretch of the file. While the walk is below a node,
everything that is written is a part of the branch of one of its children: nodes are only written when a node below
is completed and laid out, and the layout of the node itself, when the walk leaves it, writes all that is left of its
children. The node is not in that stretch. It is written later, in the piece that it shares with its siblings, and
what the siblings have written in the meantime lies in between.

The page-aware construction can record this _span_ of the children (`PAGE_AWARE_WITH_SPANS`): it writes a span node
with the start of the span for every node that is laid out, when the node is completed, with all of its children
written. The span ends with the last of the children. A node that is laid out later, because it has outgrown a page,
gets no span node: what its siblings wrote comes before its children then. Neither does a node of a deletion-aware
trie during whose walk a deletion branch that belongs to a node above it was written to the file, nor any node of a
deletion branch.

Spans, and the branches that are written as a whole, are what lets the content of one trie be copied into another
without being read: see "Copying stored branches" below.

#### Construction across pages

What makes a lookup cheap is that the nodes above the branches that are smaller than a page are few, and close to each
other: they are what is worth keeping in memory, and with them in memory a lookup only reads the one branch that it
ends in. This does not need the branches to be within pages. The page-aware construction can be made to give that up
(`PAGE_STRADDLING_WITH_SPANS`): it keeps nodes in memory and lays the children of a node out when its branch has
become bigger than a page as above, so the same branches are written as a whole and the nodes above them are held back
and written together in the same way; but it writes the children one after the other in the order that they have when
they are written with their node, i.e. from the one that the node lists last to the first, wherever the pages end, and
never pads.

- What the writer makes of the nodes it is given has nothing between them, and the space it takes does not depend on how
  the sizes of the branches relate to the page size. What branches of a little over a half or a third of a page leave
  empty when they are kept within pages is up to a half of the file. (A span that is copied from a trie with padding
  has the padding that is inside it.)
- A branch that is no bigger than a page is in one page or in two that follow each other. A lookup that ends in such a
  branch has to read both if the part that it looks for is in the first.
- The children of a node that are written together are next to each other, in their order. A writer that takes some of
  them from this trie finds fewer and longer pieces to copy.

The immediate construction, by comparison, writes every node directly after the last of its children. A node above the
small branches is then in a page with a part of one of these, which it shares at most with nodes that it is the closest
child of, so keeping these nodes in memory takes nearly a page for each.

Wherever else this document says that something is padded, or is placed so that it stays within a page, this is not done
in this construction, neither for branches, nodes and the root nor for what is copied from another trie. Like a node
that is larger than a page, everything it writes needs file positions that are continuous across page boundaries.

## Consuming

Consuming a trie is by creating an `OnDiskTrie` over a given file, which in turn will create an `OnDiskCursor` to 
present the file's contents. Because a file is open while a cursor is walking it, this necessitates that cursors must
be closeable.

Like `InMemoryTrie`, we maintain as little information as possible while we perform a walk; we don't store the full 
path used to reach the current position, but only backtracking positions. I.e. node codes and file positions of the 
nodes that have further children, as well as either the index or the transition byte of the next child (whichever 
is more efficient for the node type).

Content that is to be presented on the return path is recorded as a backtracking entry as well, and, as in
`InMemoryTrie`, at the depth of the parent: on the parent's level the return path of a child comes after the descent
into it and before the next sibling, which is where a skip to that return-path position must find it.

A relay is a node type of its own for the reader, whose only action is to move on to its target as soon as it is
loaded, be it as a node the cursor descends into or as the node that follows a prefix node. A cursor is thus never
left on a relay: neither the node it is positioned on (which is what a tail trie is rooted at, and where the pointer
to a deletion branch is looked for), nor the node whose children it is iterating, nor any backtracking entry is one.
In the first case the relay's target also becomes the node the cursor is positioned on; in the second that remains
the prefix node.

Also like `InMemoryTrie`, on-disk range tries track the currently applicable range and handle skips by descending 
into the branch.

Corrupt input -- a damaged commit-log record or message payload -- is reported as an `UncheckedIOException` wrapping
an `IOException`. Besides lengths, the reader checks that every child it descends to ends at or before the start of the
node pointing to it, so that every walk moves towards the start of the data and terminates. Terminating is all that
is guaranteed, not work proportional to the size of the data: two pointers may legally point at the same earlier node,
so crafted input can make a walk take a number of steps exponential in its size. Once a cursor has thrown, the only
call still allowed on it is `close`.

## Content that depends on the content above it

The content of a node is normally serialized on its own, and can be read wherever a reader happens to start. Some
content is much smaller when it is written as the difference from the content above it on its path, e.g. the timestamp
of a cell as the difference from the one of its row (see `PartitionTriePayloads`). The serializers and the cursors
support this as follows, without it making any difference to the nodes or to their layout.

A serializer of such content has state and serves one writer. The trie writer tells it of all content as the walk 
reaches it (`DataSerializer.reached`), which is before the content is serialized: that happens when the walk has left 
the node, i.e. after everything below it. In between, the serializer has seen all the content that is below the node, 
and it has the content above it as the content that it was told of and has not yet been given to serialize. It can 
thus also put into a node what it only knows from what is below it, e.g. a base for the values there. A serializer is 
also told when a trie starts (`started`), which for a deletion branch is when the walk of the live trie is at the node 
that the branch belongs to and has given that node's content, and when content is left out by the writer (`dropped`).

A deserializer of such content declares the size of a _context_, a few `long` values that stand for what the content
above gives to the content below it (`DataDeserializer.contextSize`), and has no state of its own. Every time a
cursor reads the content of a node on its way down, it gives the deserializer the context of the closest content
above the node, and keeps what the deserializer leaves in its place as the context for the content below that node.
The cursor holds these contexts for the nodes with content that it is at or below, in a stack by depth, and drops the
ones of the nodes that it has left when it backtracks. Since a cursor only gets to a node through all the nodes above
it, also when it skips, it has read the content of all of them. This is why the scheme needs nothing in the file.

The places where reading does not start at the root are given the context that applies there:
- A tail cursor takes the context above its root from the cursor that it is made from, and reads the content at its
  root again. A cursor that has been closed can still be the source of tails, so nothing is modified to do this.
- A deletion branch is read with the context that the node it belongs to gives to what is below it, i.e. with the
  one that the node's live content leaves, or else the one that the node was reached with.
- All content of a range trie is read with the context that applies at the trie's root, whatever its place in the
  trie. A range cursor can thus read content away from its walk, as it does to find the range that applies at a
  position without content, and give that context to its tails.

An ordered plain trie presents the content of a node after the node's branch when it is walked in reverse, which is
too late for the content of the branch; cursors over such tries reject deserializers with a context.

A writer can leave out content that has nothing below it in its trie. A node can still have a deletion branch then,
which must therefore not be written against the content that is left out.

## Copying stored branches

All pointers are distances to something that was written earlier, so a part of the file that has a node together with
everything that the node leads to is that branch wherever it is placed. A writer that is given a trie to write (e.g.
a compaction, which writes a merge of tries) uses this to take what the trie has in stored form as it is stored, in
place of walking it and serializing its content again.

The cursors say where this can be done: `BasicCursor.storedBranch` gives the cursor of the stored trie if everything
below the current position is a branch of that trie, presented as it is. A cursor over a file gives itself. A merge
gives what its source gives for a branch that none of its other sources has anything in, and that no deletion of
another source covers; an intersection for a branch that is wholly inside it; the view of a deletion-aware trie as a
basic one where the walk is not inside a deletion branch, which includes the root of one: that whole deletion branch
is then taken with the rest. Inside a deletion branch, the view gives the branches of the live trie that are between the
deletions. Views that change what they present give nothing. The trie writer asks at every position, after the position's
own content is dealt with, and takes what it is offered if it can (inside a deletion branch only if the form of the
content says that all tries have their deletion branches at the same positions, as nothing taken there may have one):

- A branch that was written as a whole is one piece of the file that ends with the node listing the children of the
  position. That it is one, with nothing else in it, is what the absence of a scattered marker, a span node and a
  relay says (see "Scattered markers" above), so the branch is not read to establish it.
  The piece begins where the child that was written first does, which is the one that the node lists last, and so
  on down from that child: only the nodes on that way are read. The piece is copied and placed like any other
  branch that the writer has completed. A position inside a chain node has no node code of its own in the file; the
  rest of the chain is copied with the code that it would have. Only pieces that are no longer than a page of the
  result are taken. If the position has an alternate branch, that has to be such a piece as well.
- The children of a node with a span node are copied as their span, whatever its length, with the alternate branch if
  the node has one, and a node listing them where the copy has them is made in place of the one that the source has.
  Spans of 16 pages or more are placed at the offset in the page that they have in their source, to keep what is in
  them within pages; shorter ones are placed where the output is, and some of what is in them then crosses pages.

After a branch is taken the walk continues with `BasicCursor.skipBranch`.

A position that several sources of a merge have is not a branch of any of them, but what is below it is the union of
what they have there. A merge of stored tries says so by giving the cursors of all of them
(`BasicCursor.storedSources`), and the writer then makes the node of the position from the nodes that they have for
it:

- It lists the children of each source's node (`OnDiskCursor.storedChildren`). A child that only one of them has is
  taken as a _unit_: the piece of that source's file that has the node of the child, with its content, and everything
  below it. It is found like the piece below a position. If the node is itself the end of one piece, its children are
  next to each other, and it is an error if one does not begin where the one listed after it ends.
- A child that several sources have is made from the units that they have for it, if all of them have it as one and
  the serializer has something that can merge them (see "Merging stored branches" below). Otherwise it is walked.
- The writer tells the cursor which children it has left to the walk (`BasicCursor.storedChildrenTaken`). The
  cursors of the sources leave out the others by themselves, so that neither the merge nor anything above it is
  shown what was taken.

Where the units of a node take more than half a page together, they are written to the output at once, in the order
that their source has them in, and the node lists its children where they are. The ones that are next to each other
in the source go in one write, and none is made to cross a page: the output is padded when the next one does not
fit what is left of a page, which is why only units of up to an eighth of a page are written this way. The larger
ones, and the units of nodes that have less to take, are kept as bytes and placed by the layout like any other branch
that has been completed, so that a small node stays in one piece with its children. A node that has children
written at once is itself written as soon as it is completed, directly after the rest of its children: with a span
node, by which the result can be taken in turn, unless it turns out to be the end of one piece.

Everything else is walked: the nodes above these, and what is not stored as one piece or one span.

What is copied was written by the serializer of another trie. The two must write the same bytes for the same content,
which they tell by `storedFormat`: the writer takes branches only from cursors whose deserializer gives an object that
is equal to the one of its serializer. If the content depends on the content above it, a copied branch was written
against the context that its source had at that point. The serializer is asked whether the trie that is being written
gives the same one there (`hasContext`), and can provide content that makes it so (`contextContent`), which the writer
places at the root of what it copies if the position has no content; otherwise the branch is walked. The units of a
source for which this is not so are given to what merges units, which writes them for the context that the result has,
or are walked if there is no such thing. Of the sources of a node, the one with the most to take is asked first: where
the content above has yet to settle what it gives, the first one asked decides.

An alternate branch at the position can depend on another part of the context, for which nothing can be provided, and is
asked about on its own (`hasAlternateBranchContext`). The ones further down have what they depend on in what is copied
with them.

The serializer is told of everything that is taken (`storedTaken`), with its path and the cursor that has it. The
children of a position are told when the walk reaches the position, before any of its other children is walked,
whichever of them come first in the trie. It is not told what the keys in what was taken are: a consumer that needs
them has to have them from elsewhere, as the writer of trie sstables has what its filter needs from the filters of
its sources.

## Merging stored branches

Where several stored tries have new versions of the same things, there is little that only one of them has. What they
have for a child of a position is then merged in the form that it is stored in, without walking it: a
`StoredBranchMerger` is given the bytes of the units that the sources have for the child, and makes the bytes of the
unit of the merged child, which the node writer takes like one that is copied. This saves what a position costs in a
walk (a step of the cursor of every source and of the ones that merge and view them, the objects that are made of the
content, and a node for the writer to size and place), which is most of what a merge spends on small content.

What makes this simple is that everything in a piece is where it is expected: the child that a node lists first ends
where the node begins, every other one ends where the one before it begins, the last one begins where the piece does, and
there is nothing else in it. This and the order of the transitions are checked wherever the merge goes, so that a
damaged node in one of the sources gives an error, and does not make the merge miss what the others have. (Damage that
leaves the nodes where they are expected, e.g. in a timestamp, is not noticed, here or in a walk. What is copied is not
followed: a wrong pointer to a child that is next to it can cost it its first bytes.) The units are followed from their
ends, all of them together:

- The transitions that all of them begin with are passed at once, by comparing the bytes of their chain nodes.
- The contents that they have at a position are merged by the serializer's part of the merger
  (`StoredBranchMerger.mergeContents`), which knows their form. It is told where they are, and writes the result.
- The children of the nodes are listed. The ones that only one of the units has, and that are next to each other in it,
  are copied together. The ones that several units have are merged like the units themselves, starting with the last one
  of the node. The node that lists the results is written after them.
- What only one of the units has below a position is copied.

The result is what a writer makes of the merged branch where that fits a page: the nodes are of the types that it would
choose. (Only the chains in what is copied can be divided between nodes in another way, if they were in the source.)

If the content depends on the content above it, every unit has the context of its source, and the result has the one that
it will be read with. The contexts below a content are given by the merger's part that merges it, for every unit and for
the result. All that is written is written for the context of the result. What only one unit has is copied where that is
the context that the unit has; where it is not, it is followed to the first content on every path, which is written
again, and a node that several paths go through before their first content is given content that changes the context
(`StoredBranchMerger.writeContext`).

The units of merged children are written at once where the ones that are copied are (what decides this includes the
longest of the units for every child that is to be merged), in the descending order of their transitions, and whatever
their size.
To not leave a large part of the pages empty, one that is longer than an eighth of a page is only moved to the next page
if no more than that is left of the current one, and is otherwise in both. It is still one piece, and reading something
in it takes the first of the two pages only if the thing is there, as it does when the children of a node were written
apart from it.

A child is walked as before if one of its sources does not have it as one piece, if the result would be longer than a
page (which is known when the merge comes to it, and expected without trying where the previous results say so), if there
is content that the serializer's part cannot merge, e.g. two versions of a counter, which have to be added up, or if the
units have more than 64 nodes in common on one path. The walk then takes or merges what is below the child, if that is
possible. The serializer is told of every child that was merged (`storedMerged`).

#### With deletion branches

The units of a deletion-aware trie (see below) can have deletion branches in them. The merger of such a trie
(`StoredDeletionAwareBranchMerger`) follows the ones of all units together with their live branches, and writes what
becomes of the two to two outputs. The deletion branch that this makes is then put in front of what the node that it
belongs to has below it in the live branch, which is where a writer has it.

- Because the merge starts with the last position, the deletion that a source has open at some point is the one that the
  last marker the merge has met in it has on its left side. The deletion of the result is the one that supersedes the
  others.
- The markers that the units have at a position are merged to one with the deletion of the result after it and before it,
  which is left out if that is the same.
- Live content is merged first, and what this gives is then changed as the deletion that is open at its position
  requires. No source has anything that its own deletions delete, so this is only needed below deletions of other sources
  than the one of the content.
- What only one of the units has, of both kinds, is copied where no other source has a deletion open, if it does not need
  another context. For a branch of deletions only the part of the context that alternate branches depend on matters; if
  that is another one, the branch is merged by itself, which writes its markers again.
- With the bounds of the timestamps that a source has, many of its branches need not be looked at: one is left out when
  the open deletion is as new as the newest data of its source, and nothing has to be deleted in it when it is older than
  the oldest. In the second case, the branches of all sources between two markers are merged like those of a trie
  without deletions.

A deletion branch can also be too large for a unit, as in a partition that does not fit a page. It is walked, and at each
of its positions the writer asks the cursor for what the stored tries have there (`BasicDeletionAwareCursor.storedUnits`):
each of them can have a unit of its live trie, a unit of the deletion branch, whose nodes are elsewhere, and a deletion
that applies where the position begins. The merger makes one unit for each of the two tries that are being written
(`StoredDeletionAwareBranchMerger.mergeInside`), and the walk goes on after the position (`skipPosition`).

This is only done if in every source the deletion that applies after the position is the one that applies before it, i.e.
if all ranges that begin in the units also end there. The walk is then as if there had been no deletions at the position:
the ones that are open remain so, in the sources, in the merge and in what is written. The last marker of a unit of the
deletion branch tells this. A position that has only one end of a range below it is walked, down to where this is not so
any more. As with the nodes of several tries, positions of a depth at which this was in vain are left alone for a while.

#### What has to be looked at

Some of what a source has can have to be changed or left out whatever the others have, e.g. a tombstone that is old enough
to be purged, or data that has expired. The form that a trie is stored in tells if there may be something like that
(`DataSerializer.needsMerger`). If so, nothing of it is copied without having been looked at: what only this source has is
given to the merger too, as the one unit of its position.

Most of it usually stays as it is, and merging it to find that out costs several times as much as copying it. The merger
therefore scans it first (`StoredDeletionAwareBranchMerger.scan`). The nodes of a piece are next to each other, and starting
from its end they are in the order in which a walk comes to them, so one pass over its bytes, for which no children have to
be listed and nothing is written, finds all contents. The serializer's part of the merger is given each with the context
that it was written with (`scanContent`, `scanMarker`), and tells if the result is to have it as it is.

- If this is so for all of them, the branch is copied.
- If all live content is deleted by a deletion of another source, the branch is skipped. A branch is also scanned if this
  cannot be told from the timestamps that its source has.
- Otherwise the same is done with its parts, down to the content that changes, which is all that is merged. The place where
  the scan has come to it is noted, so that what has it in it is not scanned in vain.

Where everything changes, e.g. because all data has expired, scans only add to the time that the merge takes. After a number
of them in vain, most branches are merged without one, until one of the scans that are still made finds nothing that changes.

## Range and deletion-aware tries

Range tries, deletion branches among them, are always written ordered: a boundary that is presented before a node's
branch is stored on the node's descent side and one presented after it on the ascent side. A range cursor also
reports the range state at its position. It follows it from the boundaries it passes, and after a skip, which can land
inside a range, works it out from the nearest content below the position it landed on. A tail of a range trie presents
at its root, as boundaries, the ranges that are open there.

A deletion-aware trie consists of a live trie, written unordered with content on the descent side only, whose nodes can
point to a deletion branch: a range trie written in the same stream before the node, whose root the node's
ascent-side slot gives as a delta from the start of the node (see the generic content nodes above). The reader flags
such a node with `MAY_HAVE_DELETION_BRANCH_BIT` from the node code alone, and only reads the slot when the cursor is
asked for the branch.
