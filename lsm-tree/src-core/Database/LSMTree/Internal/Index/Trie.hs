{-# OPTIONS_HADDOCK not-home #-}

{-|
    A fence pointer index that stores key separators in a trie.

    For each page, or each group of pages that holds a single key–value pair
    whose value overflows, the index stores a /separator/. The separator of the
    first group is the empty string. The separator of every other group is the
    shortest prefix of the group's first key that is greater than the last key
    of the preceding group. Searching for a key yields the group with the
    largest separator that is less than or equal to the key.

    The separators are stored in a /path-compressed trie/: a node for every
    separator and for every position where two separators branch, with each
    edge labelled by the bytes between the two nodes. A node that corresponds
    to a separator is /terminal/ and records the number of pages of its group.
    Since the separators are strictly increasing, the groups are in preorder:
    the group of a node comes before the groups in the subtrees of its
    children, and the children are ordered by the first byte of their edge
    labels.

    The trie is serialised in /postorder/, so that every node comes after its
    children and can refer to them by how far back they are. This makes it
    possible to write out a node as soon as its subtree is complete, which is
    the case as soon as a separator arrives that does not have the node's path
    as a prefix. A search walks down from the root, which is the last node, and
    only ever needs the nodes on the path of the key plus the rightmost path
    of one subtree.

    Each node stores the number of pages in the subtree of each child, so that
    a search can compute page numbers while walking down, without visiting
    the subtrees it skips.

    See @doc/format-run.md@ for the serialised format.
-}
module Database.LSMTree.Internal.Index.Trie
(
    IndexTrie (IndexTrie),
    search,
    sizeInPages,
    headerLBS,
    finalLBS,
    fromSBS,

    -- * Building blocks shared with the accumulator
    commonPrefixLength,
    separator,
    varintBytes
)
where

import           Control.DeepSeq (NFData (rnf))
import           Control.Exception (assert)
import           Control.Monad (unless, when)
import           Data.Bits (shiftL, unsafeShiftR, (.&.), (.|.))
import           Data.ByteString.Builder (toLazyByteString, word8)
import           Data.ByteString.Builder.Extra (word32Host, word64Host)
import           Data.ByteString.Lazy (LazyByteString)
import           Data.ByteString.Short (ShortByteString (SBS))
import           Data.Primitive.ByteArray (ByteArray (ByteArray),
                     indexByteArray, sizeofByteArray)
import qualified Data.Vector.Primitive as VP
import           Data.Word (Word32, Word64, Word8, byteSwap32)
import           Database.LSMTree.Internal.Entry (NumEntries (NumEntries))
import           Database.LSMTree.Internal.Page (NumPages (NumPages),
                     PageNo (PageNo), PageSpan (PageSpan))
import           Database.LSMTree.Internal.Serialise
                     (SerialisedKey (SerialisedKey'))
import           Database.LSMTree.Internal.Vector (mkPrimVector)

{-|
    The type–version indicator for the trie index and its serialisation format
    as supported by this module.
-}
supportedTypeAndVersion :: Word32
supportedTypeAndVersion = 0x0301

{-|
    A fence pointer index that stores key separators in a trie.

    A value @IndexTrie nodes rootOffset groupCount pageCount@ consists of the
    following components:

      * @nodes@ is the sequence of serialised nodes, in postorder, in the
        format described in @doc/format-run.md@.

      * @rootOffset@ is the offset of the root node in @nodes@. The root is
        the last node.

      * @groupCount@ is the number of groups, which is the number of terminal
        nodes.

      * @pageCount@ is the number of pages.

    The following properties must hold, and 'fromSBS' checks them:

      * If there are groups, the root is terminal, so that the first separator
        is empty.

      * Every terminal node has a group page count between 1 and 2^32, the
        most that a page with overflow pages can have.

      * Every node that is not terminal has at least two children.

      * Every child entry has a non-empty label, and the labels of the children
        of a node start with strictly increasing bytes.

      * The subtree page counts of the child entries are the sums of the group
        page counts in the respective subtrees, and all of them add up to
        @pageCount@.

      * The nodes are laid out in postorder without gaps, and the subtree of
        the root covers all of @nodes@.

    The vector may be a slice of the serialised index (see 'fromSBS').
-}
data IndexTrie = IndexTrie
                     !(VP.Vector Word8) -- Nodes
                     !Int               -- Offset of the root node
                     !Int               -- Number of groups
                     !Int               -- Number of pages
    deriving stock (Eq, Show)

instance NFData IndexTrie where

    rnf (IndexTrie nodes rootOffset groupCount pageCount)
        = rnf nodes      `seq`
          rnf rootOffset `seq`
          rnf groupCount `seq`
          rnf pageCount

-- * Building blocks

-- | Yields the length of the longest common prefix of two byte vectors.
commonPrefixLength :: VP.Vector Word8 -> VP.Vector Word8 -> Int
commonPrefixLength xs ys = go 0 where

    limit :: Int
    !limit = min (VP.length xs) (VP.length ys)

    go :: Int -> Int
    go !i | i < limit && VP.unsafeIndex xs i == VP.unsafeIndex ys i = go (i + 1)
          | otherwise                                             = i
{-# INLINE commonPrefixLength #-}

{-|
    Yields the shortest prefix of the second key that is greater than the first
    key.

    The first key must be less than the second one. Then their longest common
    prefix is shorter than the second key, and the prefix that is one byte
    longer than it is greater than the first key.
-}
separator :: VP.Vector Word8 -> VP.Vector Word8 -> VP.Vector Word8
separator lesser greater = assert (lesser < greater) $
                           VP.take (succ (commonPrefixLength lesser greater))
                                   greater

{-|
    The largest number that the serialised format can store in a variable-length
    number, which has at most 5 bytes.

    This needs 'Int' to have more than 35 bits, which holds because @lsm-tree@
    only supports 64-bit systems.
-}
maxVarintValue :: Int
maxVarintValue = 2 ^ (35 :: Int) - 1

{-|
    Yields the variable-length encoding of a number: 7 bits per byte, least
    significant group first, with the most significant bit of each byte set
    exactly if more bytes follow.

    The number must be between 0 and @maxVarintValue@. Values that are
    serialised this way are lengths of labels, numbers of pages, numbers of
    children and distances between nodes, which are far below this bound in
    practice; a violation is a bug, so we raise an error.
-}
varintBytes :: Int -> VP.Vector Word8
varintBytes value
    | value < 0 || value > maxVarintValue
        = error "Database.LSMTree.Internal.Index.Trie.varintBytes: \
                \value out of range"
    | otherwise
        = VP.fromList (go value)
    where

    go :: Int -> [Word8]
    go rest | rest < 0x80 = [fromIntegral rest]
            | otherwise   = (fromIntegral (rest .&. 0x7F) .|. 0x80) :
                            go (rest `unsafeShiftR` 7)

-- * Decoding of nodes

{-|
    Decodes a variable-length number starting at a given offset, without any
    checks. Yields the number and the offset after it.
-}
unsafeVarintAt :: VP.Vector Word8 -> Int -> (Int, Int)
unsafeVarintAt bytes offset0
    | byte0 < 0x80 = (fromIntegral byte0, succ offset0)
    | otherwise    = go 0 0 offset0
    where

    -- Most numbers fit into a single byte, so we handle this case separately.
    byte0 :: Word8
    !byte0 = VP.unsafeIndex bytes offset0

    go :: Int -> Int -> Int -> (Int, Int)
    go !acc !shift !offset
        | byte < 0x80 = (acc', succ offset)
        | otherwise   = go acc' (shift + 7) (succ offset)
        where

        byte :: Word8
        !byte = VP.unsafeIndex bytes offset

        acc' :: Int
        !acc' = acc .|. (fromIntegral (byte .&. 0x7F) `shiftL` shift)
{-# INLINE unsafeVarintAt #-}

{-|
    The head of a decoded node: the number of children, the number of pages of
    the node's group (zero if the node is not terminal), and the offset of the
    first child entry.
-}
data NodeHead = NodeHead !Int !Int !Int

-- | Decodes the head of the node starting at a given offset, without checks.
unsafeNodeHeadAt :: VP.Vector Word8 -> Int -> NodeHead
unsafeNodeHeadAt nodes offset
    | header .&. 1 == 0 = NodeHead childCount 0 offset1
    | otherwise         = let

                              groupPages, offset2 :: Int
                              (!groupPages, !offset2) = unsafeVarintAt nodes
                                                                       offset1

                          in NodeHead childCount groupPages offset2
    where

    header, offset1 :: Int
    (!header, !offset1) = unsafeVarintAt nodes offset

    childCount :: Int
    !childCount = header `unsafeShiftR` 1
{-# INLINE unsafeNodeHeadAt #-}

{-|
    A decoded child entry: the offset and length of the label, the number of
    pages in the child's subtree, the offset of the child node, and the offset
    of the next child entry.
-}
data ChildEntry = ChildEntry !Int !Int !Int !Int !Int

{-|
    Decodes the child entry starting at a given offset, without checks. The
    first argument is the offset of the node that the entry belongs to, which
    the distance to the child is relative to.
-}
unsafeChildEntryAt :: VP.Vector Word8 -> Int -> Int -> ChildEntry
unsafeChildEntryAt nodes nodeOffset offset
    = ChildEntry labelOffset labelLength subtreePages (nodeOffset - distance)
                 offset3
    where

    labelLength, labelOffset, subtreePages, distance, offset2, offset3 :: Int
    (!labelLength, !labelOffset) = unsafeVarintAt nodes offset
    offset1 = labelOffset + labelLength
    (!subtreePages, !offset2) = unsafeVarintAt nodes offset1
    (!distance, !offset3) = unsafeVarintAt nodes offset2
{-# INLINE unsafeChildEntryAt #-}

-- * Search

{-|
    A candidate result of a search: either the group of a terminal node, given
    by its first page and its number of pages, or the last group of a subtree,
    given by the offset of the subtree's root and the page after the subtree.
-}
data Candidate = GroupAt !Int !Int | LastGroupOf !Int !Int

{-|
    For a specification of this operation, see the documentation of [its
    type-agnostic version]('Database.LSMTree.Internal.Index.search').

    More precisely, the result is the page span of the group with the largest
    separator that is less than or equal to the given key. For a key @k@, this
    has the following consequences:

      * Every key stored in a page before the page span is less than @k@.

      * Every key stored in a page after the page span is greater than @k@.

    As a result, if @k@ is in the run, the result is the page span of the
    key–value pair with key @k@. If @k@ is not in the run, the result is either
    the page span that 'Database.LSMTree.Internal.Index.Ordinary.search' yields
    or the page span immediately before it, and in the latter case all keys of
    the page span are less than @k@.

    Like the ordinary index, an index without pages yields @PageSpan 0 0@.
-}
search :: SerialisedKey -> IndexTrie -> PageSpan
search (SerialisedKey' key) (IndexTrie nodes rootOffset groupCount _)
    | groupCount <= 0 = PageSpan (PageNo 0) (PageNo 0)
    | otherwise       = resolve (descend rootOffset 0 0 (GroupAt 0 1))
    where

    keyLength :: Int
    !keyLength = VP.length key

    {-
        Yields the length of the longest common prefix of the label at the
        given offset with the given length and the part of the key starting at
        the given position.
    -}
    labelCommonPrefixLength :: Int -> Int -> Int -> Int
    labelCommonPrefixLength offset len start = go 0 where

        go :: Int -> Int
        go !i | i < len                               &&
                start + i < keyLength                 &&
                VP.unsafeIndex nodes (offset + i) ==
                VP.unsafeIndex key (start + i)
                  = go (succ i)
              | otherwise
                  = i

    {-
        Walks down from the node at the given offset, whose path is the prefix
        of the key of the given length and whose subtree starts at the given
        page. The candidate is the best one found so far, which is the group of
        the deepest terminal node on the path, or the last group of a subtree
        to the left of the path.
    -}
    descend :: Int -> Int -> Int -> Candidate -> Candidate
    descend !offset !keyPos !page !candidate0
        = children 0 childrenOffset childrenPage candidate1
        where

        NodeHead childCount groupPages childrenOffset
            = unsafeNodeHeadAt nodes offset

        -- The node's path is a prefix of the key, so its group is a candidate.
        candidate1 :: Candidate
        !candidate1 | groupPages > 0 = GroupAt page groupPages
                    | otherwise      = candidate0

        childrenPage :: Int
        !childrenPage = page + groupPages

        -- Scans the child entries in order.
        children :: Int -> Int -> Int -> Candidate -> Candidate
        children !index !entryOffset !subtreePage !candidate
            | index >= childCount || keyPos >= keyLength
                -- No more children, or no child can be a prefix of the key.
                = candidate
            | firstByte < keyByte
                -- The whole subtree is less than the key.
                = children (succ index)
                           nextEntry
                           (subtreePage + subtreePages)
                           (LastGroupOf childOffset (subtreePage + subtreePages))
            | firstByte > keyByte
                -- This subtree and the following ones are greater than the
                -- key.
                = candidate
            | common == labelLength
                -- The child's path is a prefix of the key.
                = descend childOffset (keyPos + labelLength) subtreePage candidate
            | keyPos + common < keyLength &&
              VP.unsafeIndex nodes (labelOffset + common) <
              VP.unsafeIndex key (keyPos + common)
                -- The label diverges from the key below it, so the whole
                -- subtree is less than the key.
                = LastGroupOf childOffset (subtreePage + subtreePages)
            | otherwise
                -- The key ends inside the label or diverges below it, so the
                -- whole subtree is greater than the key.
                = candidate
            where

            {-
                These bindings are only valid when there is a child entry and
                the key is not exhausted, so they must not be strict: the
                guards check this first.
            -}
            ChildEntry labelOffset labelLength subtreePages childOffset
                       nextEntry
                = unsafeChildEntryAt nodes offset entryOffset

            firstByte, keyByte :: Word8
            firstByte = VP.unsafeIndex nodes labelOffset
            keyByte = VP.unsafeIndex key keyPos

            common :: Int
            common = labelCommonPrefixLength labelOffset labelLength keyPos

    -- Turns a candidate into a page span.
    resolve :: Candidate -> PageSpan
    resolve (GroupAt page groupPages)
        = PageSpan (PageNo page) (PageNo (page + groupPages - 1))
    resolve (LastGroupOf offset endPage)
        = PageSpan (PageNo (endPage - lastGroupPages offset))
                   (PageNo (pred endPage))

    {-
        Yields the number of pages of the last group in the subtree of the node
        at the given offset, which is the group of the rightmost node, a
        terminal node without children.
    -}
    lastGroupPages :: Int -> Int
    lastGroupPages !offset
        | childCount == 0 = groupPages
        | otherwise       = lastGroupPages (lastChild 0 childrenOffset)
        where

        NodeHead childCount groupPages childrenOffset
            = unsafeNodeHeadAt nodes offset

        lastChild :: Int -> Int -> Int
        lastChild !index !entryOffset
            | succ index == childCount = childOffset
            | otherwise                = lastChild (succ index) nextEntry
            where

            ChildEntry _ _ _ childOffset nextEntry
                = unsafeChildEntryAt nodes offset entryOffset

{-|
    For a specification of this operation, see the documentation of [its
    type-agnostic version]('Database.LSMTree.Internal.Index.sizeInPages').
-}
sizeInPages :: IndexTrie -> NumPages
sizeInPages (IndexTrie _ _ _ pageCount) = NumPages (fromIntegral pageCount)

-- * Serialisation

-- | The size of the header in bytes.
headerSize :: Int
headerSize = 8

-- | The size of the footer in bytes, excluding padding.
footerSize :: Int
footerSize = 40

-- | Yields the number of padding bytes needed after the nodes.
paddingSize :: Int -> Int
paddingSize nodesSize = negate (headerSize + nodesSize) .&. 7

{-|
    For a specification of this operation, see the documentation of [its
    type-agnostic version]('Database.LSMTree.Internal.Index.headerLBS').

    The type–version indicator is padded to 64 bits.
-}
headerLBS :: LazyByteString
headerLBS = toLazyByteString $
            word32Host supportedTypeAndVersion <> word32Host 0

{-|
    For a specification of this operation, see the documentation of [its
    type-agnostic version]('Database.LSMTree.Internal.Index.finalLBS').

    The output consists of padding to 64 bits, followed by the footer: the size
    of the nodes in bytes, the offset of the root node, the number of groups,
    the number of pages, and the number of key–value pairs of the run.
-}
finalLBS :: NumEntries -> IndexTrie -> LazyByteString
finalLBS (NumEntries keyCount)
         (IndexTrie nodes rootOffset groupCount pageCount)
    = toLazyByteString $
      mconcat (replicate (paddingSize nodesSize) (word8 0)) <>
      word64Host (fromIntegral nodesSize)                   <>
      word64Host (fromIntegral rootOffset)                  <>
      word64Host (fromIntegral groupCount)                  <>
      word64Host (fromIntegral pageCount)                   <>
      word64Host (fromIntegral keyCount)
    where

    nodesSize :: Int
    !nodesSize = VP.length nodes

-- * Deserialisation

{-|
    For a specification of this operation, see the documentation of [its
    type-agnostic version]('Database.LSMTree.Internal.Index.fromSBS').

    The resulting index uses the given byte string as its backing memory. All
    nodes are checked, so that 'search' can access the nodes without bounds
    checks.
-}
fromSBS :: ShortByteString -> Either String (NumEntries, IndexTrie)
fromSBS (SBS unliftedByteArray) = do
    when (fullSize `rem` 8 /= 0)
         (Left "Length is not a multiple of 64 bits")
    when (fullSize < headerSize + footerSize)
         (Left "Doesn't contain header and footer")
    when (typeAndVersion == byteSwap32 supportedTypeAndVersion)
         (Left "Non-matching endianness")
    when (typeAndVersion /= supportedTypeAndVersion)
         (Left "Unsupported type or version")
    when ((indexByteArray byteArray 1 :: Word32) /= 0)
         (Left "Non-zero header padding")
    nodesSize  <- footerInt 5
    rootOffset <- footerInt 4
    groupCount <- footerInt 3
    pageCount  <- footerInt 2
    keyCount   <- footerInt 1
    let

        bodySize :: Int
        !bodySize = fullSize - headerSize - footerSize

    when (nodesSize > bodySize || rootOffset > bodySize ||
          groupCount > bodySize)
         (Left "Size information is too large")
    let

        padding :: Int
        !padding = paddingSize nodesSize

    when (headerSize + nodesSize + padding + footerSize /= fullSize)
         (Left "Size information does not match the length")
    unless (all ((== (0 :: Word8)) . indexByteArray byteArray)
                [headerSize + nodesSize .. headerSize + nodesSize + padding - 1])
           (Left "Non-zero padding after the nodes")
    let

        nodes :: VP.Vector Word8
        !nodes = mkPrimVector headerSize nodesSize byteArray

    checkNodes nodes rootOffset groupCount pageCount
    pure (NumEntries keyCount, IndexTrie nodes rootOffset groupCount pageCount)
    where

    byteArray :: ByteArray
    byteArray = ByteArray unliftedByteArray

    fullSize :: Int
    fullSize = sizeofByteArray byteArray

    typeAndVersion :: Word32
    typeAndVersion = indexByteArray byteArray 0

    -- Reads the given 64-bit word, counting from the end, as an 'Int'.
    footerInt :: Int -> Either String Int
    footerInt indexFromEnd
        | toInteger word > toInteger (maxBound :: Int)
            = Left "Size information not representable as Int"
        | otherwise
            = Right (fromIntegral word)
        where

        word :: Word64
        word = indexByteArray byteArray (fullSize `quot` 8 - indexFromEnd)

{-|
    Checks that nodes fulfil the properties stated in the documentation of
    'IndexTrie' for the given root offset and numbers of groups and pages.
-}
checkNodes :: VP.Vector Word8 -> Int -> Int -> Int -> Either String ()
checkNodes nodes rootOffset groupCount pageCount
    | groupCount == 0
        = do
              when (nodesSize /= 0) (Left "Nodes without groups")
              when (rootOffset /= 0) (Left "Root offset without groups")
              when (pageCount /= 0) (Left "Pages without groups")
    | otherwise
        = do
              when (rootOffset >= nodesSize) (Left "Root offset out of bounds")
              Subtree start end groups pages terminal <- checkNode rootOffset
              unless terminal (Left "Root is not terminal")
              when (start /= 0) (Left "Nodes before the root's subtree")
              when (end /= nodesSize) (Left "Nodes after the root")
              when (groups /= groupCount)
                   (Left "Number of groups does not match the nodes")
              when (pages /= pageCount)
                   (Left "Page counts do not add up to the number of pages")
    where

    nodesSize :: Int
    !nodesSize = VP.length nodes

    -- Checks a node and its subtree.
    checkNode :: Int -> Either String Subtree
    checkNode offset = do
        (header, offset1) <- varintAt offset
        let

            childCount :: Int
            !childCount = header `unsafeShiftR` 1

            terminal :: Bool
            !terminal = header .&. 1 == 1

        (groupPages, offset2)
            <- if terminal
                   then do
                            (groupPages, offset2) <- varintAt offset1
                            when (groupPages == 0 ||
                                  groupPages >
                                  succ (fromIntegral (maxBound :: Word32)))
                                 (Left "Invalid group page count")
                            pure (groupPages, offset2)
                   else do
                            when (childCount < 2)
                                 (Left "Non-terminal node with fewer than \
                                       \two children")
                            pure (0, offset1)
        checkChildren offset
                      childCount
                      offset2
                      Nothing
                      offset
                      offset
                      (fromEnum terminal)
                      groupPages
                      terminal

    {-
        Checks the child entries of a node, given the offset of the node, the
        number of remaining entries, the offset of the next entry, the first
        byte of the previous label, the start of the node's subtree, the
        offset after the previous child's subtree, and the numbers of groups
        and pages so far.

        Without children, the subtree starts at the node itself; otherwise it
        starts where the first child's subtree starts. Every further child's
        subtree must start where the previous one ends, and the node must
        start where the last child's subtree ends.
    -}
    checkChildren :: Int
                  -> Int
                  -> Int
                  -> Maybe Word8
                  -> Int
                  -> Int
                  -> Int
                  -> Int
                  -> Bool
                  -> Either String Subtree
    checkChildren nodeOffset remaining entryOffset previousByte subtreeStart
                  previousEnd groups pages terminal
        | remaining == 0
            = do
                  when (isChild && nodeOffset /= previousEnd)
                       (Left "Node does not follow its last child's subtree")
                  pure (Subtree subtreeStart entryOffset groups pages terminal)
        | otherwise
            = do
                  (labelLength, labelOffset) <- varintAt entryOffset
                  when (labelLength == 0) (Left "Empty label")
                  when (labelLength > nodesSize - labelOffset)
                       (Left "Label is out of bounds")
                  let

                      firstByte :: Word8
                      !firstByte = VP.unsafeIndex nodes labelOffset

                  when (maybe False (>= firstByte) previousByte)
                       (Left "Labels are not increasing")
                  (subtreePages, offset1) <- varintAt (labelOffset + labelLength)
                  (distance, offset2) <- varintAt offset1
                  when (distance == 0 || distance > nodeOffset)
                       (Left "Child offset is out of bounds")
                  let

                      childOffset :: Int
                      !childOffset = nodeOffset - distance

                  Subtree childStart childEnd childGroups childPages _
                      <- checkNode childOffset
                  when (isChild && childStart /= previousEnd)
                       (Left "Child subtree does not follow the previous one")
                  when (childPages /= subtreePages)
                       (Left "Subtree page count does not match the subtree")
                  checkChildren nodeOffset
                                (pred remaining)
                                offset2
                                (Just firstByte)
                                (if isChild then subtreeStart else childStart)
                                childEnd
                                (groups + childGroups)
                                (pages + childPages)
                                terminal
        where

        -- Whether a child has been checked already.
        isChild :: Bool
        isChild = previousByte /= Nothing

    -- Decodes a variable-length number with bounds checks.
    varintAt :: Int -> Either String (Int, Int)
    varintAt = loop 0 0 where

        loop :: Int -> Int -> Int -> Either String (Int, Int)
        loop !acc !shift !offset
            | offset >= nodesSize = Left "Number is out of bounds"
            | shift >= 35         = Left "Number is too long"
            | byte == 0 && shift > 0
                -- A final zero byte could be left out, so the encoding would
                -- not be the shortest one, which the format requires.
                                  = Left "Number is not in shortest form"
            | byte < 0x80         = Right (acc', succ offset)
            | otherwise           = loop acc' (shift + 7) (succ offset)
            where

            byte :: Word8
            !byte = VP.unsafeIndex nodes offset

            acc' :: Int
            !acc' = acc .|. (fromIntegral (byte .&. 0x7F) `shiftL` shift)

{-|
    The result of checking a subtree: the offset where the subtree starts, the
    offset after its root, its numbers of groups and pages, and whether its
    root is terminal.
-}
data Subtree = Subtree !Int !Int !Int !Int !Bool
