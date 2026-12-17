{-# OPTIONS_HADDOCK not-home #-}

{-|
    Incremental construction functionality for the fence pointer index that
    stores key separators in a trie.
-}
module Database.LSMTree.Internal.Index.TrieAcc
(
    IndexTrieAcc (..),
    OpenNode (..),
    ChildInfo (..),
    new,
    newWithDefaults,
    appendSingle,
    appendMulti,
    unsafeEnd
)
where

import           Control.Exception (assert)
import           Control.Monad.ST.Strict (ST)
import           Data.Foldable (for_)
import           Data.Maybe (maybeToList)
import           Data.Primitive.PrimVar (PrimVar, newPrimVar, readPrimVar,
                     writePrimVar)
import           Data.STRef.Strict (STRef, modifySTRef', newSTRef, readSTRef,
                     writeSTRef)
import qualified Data.Vector.Primitive as VP
import           Data.Word (Word32, Word8)
import           Database.LSMTree.Internal.Chunk (Baler, Chunk (Chunk),
                     createBaler, feedBaler, toByteVector, unsafeEndBaler)
import           Database.LSMTree.Internal.Index.Trie (IndexTrie (IndexTrie),
                     commonPrefixLength, separator, varintBytes)
import           Database.LSMTree.Internal.Serialise
                     (SerialisedKey (SerialisedKey'))

{-|
    A node of the trie whose subtree is not complete yet. These are the nodes
    on the path of the most recent separator, the /spine/. Every other node is
    complete and has been serialised.
-}
data OpenNode = OpenNode {
    -- | The label of the edge from the parent, empty for the root.
    onLabel      :: !(VP.Vector Word8),
    -- | The length of the path from the root, in bytes.
    onDepth      :: !Int,
    -- | The number of pages of the node's group, or zero if not terminal.
    onGroupPages :: !Int,
    -- | The complete children of the node, most recent first.
    onChildren   :: ![ChildInfo]
  }

-- | What a node needs to know about a complete child.
data ChildInfo = ChildInfo
                     !(VP.Vector Word8) -- Label of the edge to the child
                     !Int               -- Number of pages in the subtree
                     !Int               -- Offset of the child node

{-|
    A fence pointer index that stores key separators in a trie, under
    incremental construction.

    The accumulator keeps the spine of the trie, and it serialises a node as
    soon as a separator arrives that is not in the node's subtree. The
    serialised nodes are output incrementally through a baler, and the output
    chunks are kept, so that 'unsafeEnd' can assemble the in-memory index from
    them.
-}
data IndexTrieAcc s = IndexTrieAcc {
    -- | The baler for the serialised nodes.
    itaBaler         :: !(Baler s),
    -- | The chunks output so far, most recent first.
    itaChunks        :: !(STRef s [VP.Vector Word8]),
    -- | The spine, deepest node first. Empty before the first group.
    itaSpine         :: !(STRef s [OpenNode]),
    -- | The last key of the most recent group, or the empty key initially.
    itaLastKey       :: !(STRef s (VP.Vector Word8)),
    -- | The separator of the most recent group, or the empty key initially.
    itaLastSeparator :: !(STRef s (VP.Vector Word8)),
    -- | The number of groups so far.
    itaGroupCount    :: !(PrimVar s Int),
    -- | The number of pages so far.
    itaPageCount     :: !(PrimVar s Int),
    -- | The number of bytes of serialised nodes so far.
    itaNodesSize     :: !(PrimVar s Int)
  }

-- | Creates a new, initially empty, index.
new :: Int                   -- ^ Minimum chunk size in bytes
    -> ST s (IndexTrieAcc s) -- ^ Construction of the index
new minChunkSize = IndexTrieAcc             <$>
                   createBaler minChunkSize   <*>
                   newSTRef []                <*>
                   newSTRef []                <*>
                   (newSTRef $! VP.empty)     <*>
                   (newSTRef $! VP.empty)     <*>
                   newPrimVar 0               <*>
                   newPrimVar 0               <*>
                   newPrimVar 0

{-|
    For a specification of this operation, see the documentation of [its
    type-agnostic version]('Database.LSMTree.Internal.Index.newWithDefaults').
-}
newWithDefaults :: ST s (IndexTrieAcc s)
newWithDefaults = new 4096

{-|
    Serialises a complete node at the given offset, yielding its bytes and
    what its parent needs to know about it.
-}
serialiseNode :: Int -> OpenNode -> ([VP.Vector Word8], ChildInfo)
serialiseNode offset OpenNode {..} = (blocks, info) where

    children :: [ChildInfo]
    children = reverse onChildren

    childCount :: Int
    !childCount = length children

    subtreePages :: Int
    !subtreePages = onGroupPages +
                    sum [ pages | ChildInfo _ pages _ <- children ]

    header :: Int
    !header = 2 * childCount + fromEnum (onGroupPages > 0)

    blocks :: [VP.Vector Word8]
    blocks = varintBytes header                                   :
             [ varintBytes onGroupPages | onGroupPages > 0 ]     ++
             concat [ [varintBytes (VP.length label),
                       label,
                       varintBytes pages,
                       varintBytes (offset - childOffset)]
                    | ChildInfo label pages childOffset <- children ]

    info :: ChildInfo
    !info = ChildInfo onLabel subtreePages offset

{-|
    Serialises the deepest spine nodes until a node with at most the given
    depth is on top or only the root is left, given the current size of the
    serialised nodes. The root is never serialised here, because it is the
    last node and 'unsafeEnd' takes care of it. Yields the remaining spine, the
    blocks to output, and the new size.
-}
popSpine :: Int -> [OpenNode] -> Int -> ([OpenNode], [VP.Vector Word8], Int)
popSpine maxDepth = go [] where

    go :: [[VP.Vector Word8]]
       -> [OpenNode]
       -> Int
       -> ([OpenNode], [VP.Vector Word8], Int)
    go acc spine@(node : parent : rest) size
        | onDepth node > maxDepth
            = let

                  -- Forced, so that the spine holds no thunks.
                  !(blocks, info) = serialiseNode size node

                  parent' :: OpenNode
                  !parent' = parent { onChildren = info : onChildren parent }

              in go (blocks : acc)
                    (parent' : rest)
                    (size + sum (map VP.length blocks))
        | otherwise
            = (spine, concat (reverse acc), size)
    go acc spine size
        = (spine, concat (reverse acc), size)

{-|
    Adds a node for a group with the given first and last key and the given
    number of overflow pages.
-}
appendGroup :: forall s.
               SerialisedKey
            -> SerialisedKey
            -> Word32
            -> IndexTrieAcc s
            -> ST s (Maybe Chunk)
appendGroup (SerialisedKey' firstKey)
            (SerialisedKey' lastKey)
            overflowPageCount
            IndexTrieAcc {..}
    = do
          groupCount <- readPrimVar itaGroupCount
          pageCount <- readPrimVar itaPageCount
          nodesSize <- readPrimVar itaNodesSize
          previousLastKey <- readSTRef itaLastKey
          previousSeparator <- readSTRef itaLastSeparator
          spine <- readSTRef itaSpine
          let

              groupPages :: Int
              !groupPages = 1 + fromIntegral overflowPageCount

              currentSeparator :: VP.Vector Word8
              !currentSeparator
                  | groupCount == 0 = VP.empty
                  | otherwise       = assert (previousLastKey < firstKey) $
                                      VP.force $
                                      separator previousLastKey firstKey

              common :: Int
              !common = commonPrefixLength previousSeparator currentSeparator

              spine' :: [OpenNode]
              blocks :: [VP.Vector Word8]
              nodesSize' :: Int
              (spine', blocks, nodesSize')
                  | groupCount == 0 = ([], [], nodesSize)
                  | otherwise       = popSpine common spine nodesSize

              newNode :: OpenNode
              !newNode = OpenNode {
                  onLabel      = VP.force (VP.drop common currentSeparator),
                  onDepth      = VP.length currentSeparator,
                  onGroupPages = groupPages,
                  onChildren   = []
                }

              -- The first separator is empty, so the root's label is too.
              spine'' :: [OpenNode]
              spine'' = case spine' of
                  []
                      -> assert (groupCount == 0) $
                         assert (VP.null (onLabel newNode)) $
                         [newNode]
                  top : rest
                      | onDepth top == common
                          -> newNode : top : rest
                      | otherwise
                          -> splitTop top rest

              {-
                  The top node's most recent child, which is on the previous
                  separator's path, branches off at a depth below the common
                  prefix. The edge to it is split with a new node at the depth
                  of the common prefix, which gets the new node as its second
                  child.
              -}
              splitTop :: OpenNode -> [OpenNode] -> [OpenNode]
              splitTop top rest = case onChildren top of
                  ChildInfo label pages childOffset : others
                      -> let

                             splitAt' :: Int
                             !splitAt' = common - onDepth top

                             lower :: ChildInfo
                             !lower = ChildInfo (VP.force (VP.drop splitAt' label))
                                                pages
                                                childOffset

                             middle :: OpenNode
                             !middle = OpenNode {
                                 onLabel      = VP.force (VP.take splitAt' label),
                                 onDepth      = common,
                                 onGroupPages = 0,
                                 onChildren   = [lower]
                               }

                             top' :: OpenNode
                             !top' = top { onChildren = others }

                         in assert (onDepth top < common) $
                            assert (splitAt' < VP.length label) $
                            newNode : middle : top' : rest
                  []
                      -> error "Database.LSMTree.Internal.Index.TrieAcc: \
                               \spine node without children"

          writeSTRef itaSpine $! spine''
          writePrimVar itaGroupCount (succ groupCount)
          writePrimVar itaPageCount (pageCount + groupPages)
          writePrimVar itaNodesSize nodesSize'
          writeSTRef itaLastKey $! VP.force lastKey
          writeSTRef itaLastSeparator currentSeparator
          output blocks itaBaler itaChunks

{-|
    Feeds blocks to the baler and records the chunk that it outputs, if any.
-}
output :: [VP.Vector Word8]
       -> Baler s
       -> STRef s [VP.Vector Word8]
       -> ST s (Maybe Chunk)
output [] _ _ = pure Nothing
output blocks baler chunksRef = do
    maybeChunk <- feedBaler blocks baler
    for_ maybeChunk $ \ chunk -> do
        -- Force the vector, so that the list holds no thunks.
        let !bytes = toByteVector chunk
        modifySTRef' chunksRef (bytes :)
    pure maybeChunk

{-|
    For a specification of this operation, see the documentation of [its
    type-agnostic version]('Database.LSMTree.Internal.Index.appendSingle').
-}
appendSingle :: (SerialisedKey, SerialisedKey)
             -> IndexTrieAcc s
             -> ST s (Maybe Chunk)
appendSingle (firstKey, lastKey) indexAcc
    = assert (firstKey <= lastKey) $
      appendGroup firstKey lastKey 0 indexAcc

{-|
    For a specification of this operation, see the documentation of [its
    type-agnostic version]('Database.LSMTree.Internal.Index.appendMulti').
-}
appendMulti :: (SerialisedKey, Word32)
            -> IndexTrieAcc s
            -> ST s [Chunk]
appendMulti (key, overflowPageCount) indexAcc
    = maybeToList <$> appendGroup key key overflowPageCount indexAcc

{-|
    For a specification of this operation, see the documentation of [its
    type-agnostic version]('Database.LSMTree.Internal.Index.unsafeEnd').

    This serialises the whole spine, ending with the root.
-}
unsafeEnd :: IndexTrieAcc s -> ST s (Maybe Chunk, IndexTrie)
unsafeEnd IndexTrieAcc {..} = do
    spine <- readSTRef itaSpine
    nodesSize <- readPrimVar itaNodesSize
    groupCount <- readPrimVar itaGroupCount
    pageCount <- readPrimVar itaPageCount
    let

        -- Serialises all nodes but the root, then the root.
        spine' :: [OpenNode]
        blocks :: [VP.Vector Word8]
        nodesSize' :: Int
        (spine', blocks, nodesSize') = popSpine (-1) spine nodesSize

        rootBlocks :: [VP.Vector Word8]
        rootOffset :: Int
        (rootBlocks, rootOffset) = case spine' of
            [root] -> (fst (serialiseNode nodesSize' root), nodesSize')
            []     -> assert (groupCount == 0) ([], 0)
            _      -> error "Database.LSMTree.Internal.Index.TrieAcc: \
                            \spine with more than one node left"

    writeSTRef itaSpine []
    writePrimVar itaNodesSize (nodesSize' + sum (map VP.length rootBlocks))
    fed <- output (blocks ++ rootBlocks) itaBaler itaChunks
    remnant <- unsafeEndBaler itaBaler
    chunks <- readSTRef itaChunks
    let

        {-
            The baler outputs everything it has whenever its buffer overflows,
            so at most one of the two is a chunk.
        -}
        final :: Maybe Chunk
        !final = case (fed, remnant) of
            (Just chunk, Nothing) -> Just chunk
            (Nothing, _)          -> remnant
            (Just chunk, Just rest)
                -> Just (Chunk (toByteVector chunk <> toByteVector rest))

        {-
            'VP.concat' always copies into a new array, even for a single
            vector, so the nodes do not retain the baler buffer, of which the
            remnant is a slice.
        -}
        nodes :: VP.Vector Word8
        !nodes = VP.concat $
                 reverse (map toByteVector (maybeToList remnant) ++ chunks)

        -- Forced here, so that the index holds no thunks.
        index :: IndexTrie
        !index = IndexTrie nodes rootOffset groupCount pageCount

    pure (final, index)
