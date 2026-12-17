module Test.Main where

import Prelude

import Control.Alt ((<|>))
import Control.Lazy (fix)
import Control.Monad.Error.Class (throwError, catchError)
import Control.Parallel (parallel, sequential, parTraverse, parTraverse_)
import Data.Array as Array
import Data.Bifunctor (lmap)
import Data.Either (Either(..), either, isLeft, isRight)
import Data.Foldable (sum)
import Data.Int (toNumber)
import Data.Maybe (Maybe(..))
import Data.Time.Duration (Milliseconds(..))
import Data.Traversable (traverse, traverse_)
import Effect (Effect)
import Effect.Aff (Aff, Canceler(..), runAff, runAff_, launchAff, makeAff, try, bracket, generalBracket, delay, forkAff, suspendAff, joinFiber, killFiber, never, supervise, Error, error, message)
import Effect.Aff.AVar as AVar
import Effect.Aff.Compat as AC
import Effect.Class (class MonadEffect, liftEffect)
import Effect.Console as Console
import Effect.Exception (throwException)
import Effect.Ref (Ref)
import Effect.Ref as Ref
import Effect.Unsafe (unsafePerformEffect)
import Test.Assert (assert')

newRef :: forall m a. MonadEffect m => a -> m (Ref a)
newRef = liftEffect <<< Ref.new

readRef :: forall m a. MonadEffect m => Ref a -> m a
readRef = liftEffect <<< Ref.read

writeRef :: forall m a. MonadEffect m => Ref a -> a -> m Unit
writeRef r = liftEffect <<< flip Ref.write r

modifyRef :: forall m a. MonadEffect m => Ref a -> (a -> a) -> m a
modifyRef r = liftEffect <<< flip Ref.modify r

assertEff :: String -> Either Error Boolean -> Effect Unit
assertEff s = case _ of
  Left err -> do
    Console.log ("[Error] " <> s)
    throwException err
  Right r -> do
    assert' ("Assertion failure " <> s) r
    Console.log ("[OK] " <> s)

assertEq :: forall a. Eq a => String -> a -> Aff a -> Aff Unit
assertEq s a aff = liftEffect <<< assertEff s <<< map (eq a) =<< try aff

assert :: String -> Aff Boolean -> Aff Unit
assert s aff = liftEffect <<< assertEff s =<< try aff

withTimeout :: forall a. Milliseconds -> Aff a -> Aff a
withTimeout ms aff =
  either throwError pure =<< sequential do
    parallel (try aff) <|> parallel (delay ms $> Left (error "Timed out"))

-- These run inside the main fiber: `runAff_` now queues a fiber on the pool, so
-- launching them from `Effect` would make the report order nondeterministic.
test_pure :: Aff Unit
test_pure = assertEq "pure" 42 (pure 42)

test_bind :: Aff Unit
test_bind = assertEq "bind" 44 do
  n1 <- pure 42
  n2 <- pure (n1 + 1)
  n3 <- pure (n2 + 1)
  pure n3

test_try :: Aff Unit
test_try = assert "try" do
  n <- try (pure 42)
  case n of
    Right 42 -> pure true
    _ -> pure false

test_throw :: Aff Unit
test_throw = assert "try/throw" do
  n <- try (throwError (error "Nope."))
  pure (isLeft n)

test_liftEffect :: Aff Unit
test_liftEffect = assertEq "liftEffect" 42 do
  ref <- newRef 0
  liftEffect do
    writeRef ref 42
    readRef ref

test_delay :: Aff Unit
test_delay = assert "delay" do
  delay (Milliseconds 1000.0)
  pure true

test_fork :: Aff Unit
test_fork = assert "fork" do
  ref <- newRef ""
  childDone <- AVar.empty
  _ <- forkAff do
    delay (Milliseconds 20.0)
    _ <- modifyRef ref (_ <> "child")
    AVar.put unit childDone
  _ <- modifyRef ref (_ <> "go")
  AVar.take childDone
  _ <- modifyRef ref (_ <> "parent")
  eq "gochildparent" <$> readRef ref

test_join :: Aff Unit
test_join = assert "join" do
  ref <- newRef ""
  fiber <- forkAff do
    delay (Milliseconds 10.0)
    _ <- modifyRef ref (_ <> "child")
    readRef ref
  _ <- modifyRef ref (_ <> "parent")
  eq "parentchild" <$> joinFiber fiber

test_join_throw :: Aff Unit
test_join_throw = assert "join/throw" do
  fiber <- forkAff do
    delay (Milliseconds 10.0)
    throwError (error "Nope.")
  isLeft <$> try (joinFiber fiber)

test_join_throw_sync :: Aff Unit
test_join_throw_sync = assert "join/throw/sync" do
  fiber <- forkAff (throwError (error "Nope."))
  isLeft <$> try (joinFiber fiber)

test_multi_join :: Aff Unit
test_multi_join = assert "join/multi" do
  ref <- newRef 1
  f1 <- forkAff do
    delay (Milliseconds 10.0)
    _ <- modifyRef ref (_ + 1)
    pure 10
  f2 <- forkAff do
    delay (Milliseconds 20.0)
    _ <- modifyRef ref (_ + 1)
    pure 20
  n1 <- traverse joinFiber
    [ f1
    , f1
    , f1
    , f2
    ]
  n2 <- readRef ref
  pure (sum n1 == 50 && n2 == 3)

test_suspend :: Aff Unit
test_suspend = assert "suspend" do
  ref <- newRef ""
  fiber <- suspendAff do
    delay (Milliseconds 10.0)
    modifyRef ref (_ <> "child")
  _ <- modifyRef ref (_ <> "go")
  delay (Milliseconds 20.0)
  _ <- modifyRef ref (_ <> "parent")
  _ <- joinFiber fiber
  eq "goparentchild" <$> readRef ref

test_makeAff :: Aff Unit
test_makeAff = assert "makeAff" do
  ref1 <- newRef Nothing
  ref2 <- newRef 0
  fiber <- forkAff do
    n <- makeAff \cb -> do
      writeRef ref1 (Just cb)
      pure mempty
    writeRef ref2 n
  delay (Milliseconds 50.0)
  cb <- readRef ref1
  case cb of
    Just k -> do
      liftEffect $ k (Right 42)
      _ <- joinFiber fiber
      eq 42 <$> readRef ref2
    Nothing -> pure false

test_bracket :: Aff Unit
test_bracket = assert "bracket" do
  ref <- newRef []
  let
    action s = do
      delay (Milliseconds 10.0)
      _ <- modifyRef ref (_ <> [ s ])
      pure s
  -- Observe completion, not a 40 ms deadline: three 10 ms timers can take
  -- longer under load. Joining must wait for release, so the immediate read
  -- also checks that the fiber cannot publish its result before cleanup.
  fiber <- forkAff $ bracket
    (action "foo")
    (\s -> void $ action (s <> "/release"))
    (\s -> action (s <> "/run"))
  result <- joinFiber fiber
  steps <- readRef ref
  pure $ result == "foo/run" && steps ==
    [ "foo", "foo/run", "foo/release" ]

test_bracket_nested :: Aff Unit
test_bracket_nested = assert "bracket/nested" do
  ref <- newRef []
  let
    action s = do
      delay (Milliseconds 10.0)
      _ <- modifyRef ref (_ <> [ s ])
      pure s
    bracketAction s =
      bracket
        (action (s <> "/bar"))
        (\s' -> void $ action (s' <> "/release"))
        (\s' -> action (s' <> "/run"))
  _ <- bracket
    (bracketAction "foo")
    (\s -> void $ bracketAction (s <> "/release"))
    (\s -> bracketAction (s <> "/run"))
  readRef ref <#> eq
    [ "foo/bar"
    , "foo/bar/run"
    , "foo/bar/release"
    , "foo/bar/run/run/bar"
    , "foo/bar/run/run/bar/run"
    , "foo/bar/run/run/bar/release"
    , "foo/bar/run/release/bar"
    , "foo/bar/run/release/bar/run"
    , "foo/bar/run/release/bar/release"
    ]

test_general_bracket :: Aff Unit
test_general_bracket = assert "bracket/general" do
  ref <- newRef ""
  let
    action s = do
      delay (Milliseconds 10.0)
      _ <- modifyRef ref (_ <> s)
      pure s
    bracketAction s =
      generalBracket (action s)
        { killed: \error s' -> void $ action (s' <> "/kill/" <> message error)
        , failed: \error s' -> void $ action (s' <> "/throw/" <> message error)
        , completed: \r s' -> void $ action (s' <> "/release/" <> r)
        }

  startedFoo <- AVar.empty
  f1 <- forkAff $ generalBracket (AVar.put unit startedFoo *> delay (Milliseconds 40.0) *> modifyRef ref (_ <> "foo") $> "foo")
    { killed: \error s' -> void $ action (s' <> "/kill/" <> message error)
    , failed: \error s' -> void $ action (s' <> "/throw/" <> message error)
    , completed: \r s' -> void $ action (s' <> "/release/" <> r)
    }
    (const (action "a"))
  AVar.take startedFoo
  killFiber (error "z") f1
  r1 <- try $ joinFiber f1

  f2 <- forkAff $ bracketAction "bar" (const (throwError $ error "b"))
  r2 <- try $ joinFiber f2

  f3 <- forkAff $ bracketAction "baz" (const (action "c"))
  r3 <- try $ joinFiber f3

  r4 <- readRef ref
  pure (isLeft r1 && isLeft r2 && isRight r3 && r4 == "foofoo/kill/zbarbar/throw/bbazcbaz/release/c")

test_supervise :: Aff Unit
test_supervise = assert "supervise" do
  ref <- newRef ""
  acquired <- AVar.empty
  r1 <- supervise do
    _ <- forkAff do
      bracket
        (modifyRef ref (_ <> "acquire") <* AVar.put unit acquired)
        (\_ -> void $ modifyRef ref (_ <> "release"))
        (\_ -> never)
    _ <- forkAff do
      delay (Milliseconds 200.0)
      void $ modifyRef ref (_ <> "delay")
    AVar.take acquired
    _ <- modifyRef ref (_ <> "done")
    pure "done"
  delay (Milliseconds 50.0)
  r2 <- readRef ref
  pure (r1 == "done" && r2 == "acquiredonerelease")

test_kill :: Aff Unit
test_kill = assert "kill" do
  fiber <- forkAff never
  killFiber (error "Nope") fiber
  isLeft <$> try (joinFiber fiber)

test_kill_canceler :: Aff Unit
test_kill_canceler = assert "kill/canceler" do
  ref <- newRef ""
  fiber <- forkAff do
    _ <- makeAff \_ -> pure $ Canceler \_ -> do
      delay (Milliseconds 20.0)
      liftEffect (writeRef ref "cancel")
    writeRef ref "done"
  delay (Milliseconds 50.0)
  killFiber (error "Nope") fiber
  res <- try (joinFiber fiber)
  n <- readRef ref
  pure (n == "cancel" && (lmap message res) == Left "Nope")

test_kill_bracket :: Aff Unit
test_kill_bracket = assert "kill/bracket" do
  ref <- newRef ""
  started <- AVar.empty
  let
    action n = do
      delay (Milliseconds 10.0)
      void $ modifyRef ref (_ <> n)
  fiber <-
    forkAff $ bracket
      (AVar.put unit started *> delay (Milliseconds 40.0) *> void (modifyRef ref (_ <> "a")))
      (\_ -> action "b")
      (\_ -> action "c")
  AVar.take started
  killFiber (error "Nope") fiber
  _ <- try (joinFiber fiber)
  eq "ab" <$> readRef ref

test_kill_bracket_nested :: Aff Unit
test_kill_bracket_nested = assert "kill/bracket/nested" do
  ref <- newRef []
  started <- AVar.empty
  let
    action s = do
      delay (Milliseconds 10.0)
      _ <- modifyRef ref (_ <> [ s ])
      pure s
    bracketAction s =
      bracket
        (action (s <> "/bar"))
        (\s' -> void $ action (s' <> "/release"))
        (\s' -> action (s' <> "/run"))
  fiber <-
    forkAff $ bracket
      (AVar.put unit started *> delay (Milliseconds 30.0) *> bracketAction "foo")
      (\s -> void $ bracketAction (s <> "/release"))
      (\s -> bracketAction (s <> "/run"))
  AVar.take started
  killFiber (error "Nope") fiber
  _ <- try (joinFiber fiber)
  readRef ref <#> eq
    [ "foo/bar"
    , "foo/bar/run"
    , "foo/bar/release"
    , "foo/bar/run/release/bar"
    , "foo/bar/run/release/bar/run"
    , "foo/bar/run/release/bar/release"
    ]

test_kill_general_bracket_nested :: Aff Unit
test_kill_general_bracket_nested = assert "kill/bracket/general/nested" do
  ref <- newRef []
  started <- AVar.empty
  let
    action s = do
      _ <- modifyRef ref (_ <> [ s ])
      pure unit

    bracketAction s acq =
      generalBracket acq
        { killed: \_ _ -> action (s <> "/killed")
        , failed: \_ _ -> action (s <> "/failed")
        , completed: \_ _ -> action (s <> "/completed")
        }
        ( \_ -> do
            delay (Milliseconds 10.0)
            action (s <> "/run")
        )
  fiber <- forkAff do
    bracketAction "outer" do
      action "outer/acquire"
      bracketAction "inner" do
        action "inner/acquire"
        AVar.put unit started
        delay (Milliseconds 40.0)
  AVar.take started
  killFiber (error "nope") fiber
  readRef ref <#> eq
    [ "outer/acquire"
    , "inner/acquire"
    , "inner/run"
    , "inner/completed"
    , "outer/killed"
    ]

test_kill_supervise :: Aff Unit
test_kill_supervise = assert "kill/supervise" do
  ref <- newRef []
  acquiredFoo <- AVar.empty
  acquiredBar <- AVar.empty
  let
    action s acquired = generalBracket
      (modifyRef ref (_ <> [ "acquire" <> s ]) <* AVar.put unit acquired)
      { failed: \_ _ -> void $ modifyRef ref (_ <> [ "throw" <> s ])
      , killed: \_ _ -> void $ modifyRef ref (_ <> [ "kill" <> s ])
      , completed: \_ _ -> void $ modifyRef ref (_ <> [ "complete" <> s ])
      }
      ( \_ -> do
          delay (Milliseconds 10.0)
          void $ modifyRef ref (_ <> [ "child" <> s ])
      )
  fiber <- forkAff $ supervise do
    _ <- forkAff $ action "foo" acquiredFoo
    _ <- forkAff $ action "bar" acquiredBar
    delay (Milliseconds 5.0)
    modifyRef ref (_ <> [ "parent" ])
  -- Both children must have acquired before the kill; their order is free.
  traverse_ AVar.take [ acquiredFoo, acquiredBar ]
  killFiber (error "nope") fiber
  delay (Milliseconds 20.0)
  log <- readRef ref
  let
    before s t = case Array.elemIndex s log, Array.elemIndex t log of
      Just i, Just j -> i < j
      _, _ -> false
  pure
    ( Array.sort log
        == Array.sort [ "acquirefoo", "acquirebar", "killfoo", "killbar" ]
        && before "acquirefoo" "killfoo"
        && before "acquirebar" "killbar"
    )

test_kill_finalizer_catch :: Aff Unit
test_kill_finalizer_catch = assert "kill/finalizer/catch" do
  ref <- newRef ""
  acquiring <- AVar.empty
  fiber <- forkAff $ bracket
    (AVar.put unit acquiring *> delay (Milliseconds 10.0))
    (\_ -> throwError (error "Finalizer") `catchError` \_ -> writeRef ref "caught")
    (\_ -> pure unit)
  -- Wait until the bracketed acquisition started before killing.
  AVar.take acquiring
  killFiber (error "Nope") fiber
  eq "caught" <$> readRef ref

test_kill_finalizer_bracket :: Aff Unit
test_kill_finalizer_bracket = assert "kill/finalizer/bracket" do
  ref <- newRef ""
  acquiring <- AVar.empty
  fiber <- forkAff $ bracket
    (AVar.put unit acquiring *> delay (Milliseconds 10.0))
    ( \_ -> generalBracket (pure unit)
        { killed: \_ _ -> writeRef ref "killed"
        , failed: \_ _ -> writeRef ref "failed"
        , completed: \_ _ -> writeRef ref "completed"
        }
        (\_ -> pure unit)
    )
    (\_ -> pure unit)
  AVar.take acquiring
  killFiber (error "Nope") fiber
  eq "completed" <$> readRef ref

test_parallel :: Aff Unit
test_parallel = assert "parallel" do
  ref <- newRef ""
  let
    action s = do
      delay (Milliseconds 10.0)
      _ <- modifyRef ref (_ <> s)
      pure s
  f1 <- forkAff $ sequential $
    { a: _, b: _ }
      <$> parallel (action "foo")
      <*> parallel (action "bar")
  r2 <- joinFiber f1
  r1 <- readRef ref
  pure ((r1 == "foobar" || r1 == "barfoo") && r2.a == "foo" && r2.b == "bar")

test_parallel_throw :: Aff Unit
test_parallel_throw = assert "parallel/throw" $ withTimeout (Milliseconds 1000.0) do
  ref <- newRef ""
  let
    action n s = do
      delay (Milliseconds n)
      _ <- modifyRef ref (_ <> s)
      pure s
  r1 <- try $ sequential $
    { a: _, b: _ }
      <$> parallel (action 10.0 "foo" *> throwError (error "Nope"))
      <*> parallel never
  r2 <- readRef ref
  pure (isLeft r1 && r2 == "foo")

test_kill_parallel :: Aff Unit
test_kill_parallel = assert "kill/parallel" do
  ref <- newRef []
  startedFoo <- AVar.empty
  startedBar <- AVar.empty
  let
    action started s = do
      bracket
        (pure unit)
        (\_ -> void $ modifyRef ref (_ <> [ "killed" <> s ]))
        ( \_ -> do
            AVar.put unit started
            delay (Milliseconds 10.0)
            void $ modifyRef ref (_ <> [ s ])
        )
  f1 <- forkAff $ sequential $
    parallel (action startedFoo "foo") *> parallel (action startedBar "bar")
  f2 <- forkAff do
    -- Wait until both branches are suspended in their delay, then kill.
    traverse_ AVar.take [ startedFoo, startedBar ]
    killFiber (error "Nope") f1
    modifyRef ref (_ <> [ "done" ])
  _ <- try $ joinFiber f1
  _ <- try $ joinFiber f2
  log <- readRef ref
  pure $ Array.sort log == Array.sort [ "killedfoo", "killedbar", "done" ]

test_parallel_alt :: Aff Unit
test_parallel_alt = assert "parallel/alt" do
  ref <- newRef ""
  let
    action n s = do
      delay (Milliseconds n)
      _ <- modifyRef ref (_ <> s)
      pure s
  f1 <- forkAff $ sequential $
    parallel (action 200.0 "foo") <|> parallel (action 10.0 "bar")
  r2 <- joinFiber f1
  r1 <- readRef ref
  pure (r1 == "bar" && r2 == "bar")

test_parallel_alt_throw :: Aff Unit
test_parallel_alt_throw = assert "parallel/alt/throw" do
  r1 <- sequential $
    parallel (delay (Milliseconds 10.0) *> throwError (error "Nope."))
      <|> parallel (delay (Milliseconds 60.0) $> "foo")
      <|> parallel (delay (Milliseconds 250.0) $> "bar")
  pure (r1 == "foo")

test_parallel_alt_sync :: Aff Unit
test_parallel_alt_sync = assert "parallel/alt/sync" do
  ref <- newRef []
  let
    action s = do
      bracket
        (pure unit)
        (\_ -> void $ modifyRef ref (_ <> [ "killed" <> s ]))
        (\_ -> modifyRef ref (_ <> [ s ]) $> s)
  r1 <- sequential $
    parallel (action "foo")
      <|> parallel (action "bar")
      <|> parallel (action "baz")
  r2 <- readRef ref
  -- Starting order is unspecified: any synchronous branch may win. A branch
  -- that started always runs its finalizer (`killed<s>`), and it may also have
  -- completed its `use` (`s`) before the Alt settles. A branch killed before it
  -- starts contributes nothing. So per branch: `s <= killed<s> <= 1`, and the
  -- winner necessarily has both.
  let
    names = [ "foo", "bar", "baz" ]
    count x = Array.length (Array.filter (_ == x) r2)
    known = names <> map ("killed" <> _) names
  pure
    ( Array.elem r1 names
        && count r1 == 1
        && count ("killed" <> r1) == 1
        && Array.all (\s -> count s <= count ("killed" <> s) && count ("killed" <> s) <= 1) names
        && Array.all (\chunk -> Array.elem chunk known) r2
    )

test_parallel_mixed :: Aff Unit
test_parallel_mixed = assert "parallel/mixed" do
  ref <- newRef []
  leftA <- AVar.empty
  leftC <- AVar.empty
  rightA <- AVar.empty
  rightF <- AVar.empty
  let
    action suspend s = parallel do
      suspend
      _ <- modifyRef ref (_ <> [ s ])
      pure s
  -- Keep losing branches suspended until the mixed computation cancels them.
  -- Small differences between timer deadlines do not determine race winners.
  { r1, r2, r3 } <- sequential $
    { r1: _, r2: _, r3: _ }
      <$> action (delay (Milliseconds 10.0)) "a"
      <*>
        ( action (AVar.take leftA) "a"
            <|> action (delay (Milliseconds 12.0)) "b"
            <|> action (AVar.take leftC) "c"
        )
      <*>
        ( action (AVar.take rightA) "a"
            <|> ((<>) <$> action (delay (Milliseconds 13.0)) "d" <*> action (delay (Milliseconds 14.0)) "e")
            <|> action (AVar.take rightF) "f"
        )
  -- Canceled takers must leave every value available to be taken here.
  retained <- traverse (\gate -> AVar.put unit gate *> AVar.tryTake gate)
    [ leftA, leftC, rightA, rightF ]
  r4 <- readRef ref
  pure
    ( r1 == "a" && r2 == "b" && r3 == "de"
        && Array.sort r4 == [ "a", "b", "d", "e" ]
        && retained == Array.replicate 4 (Just unit)
    )

test_kill_parallel_alt :: Aff Unit
test_kill_parallel_alt = assert "kill/parallel/alt" do
  ref <- newRef []
  startedFoo <- AVar.empty
  startedBar <- AVar.empty
  let
    action n started s = do
      bracket
        (pure unit)
        (\_ -> void $ modifyRef ref (_ <> [ "killed" <> s ]))
        ( \_ -> do
            AVar.put unit started
            delay (Milliseconds n)
            void $ modifyRef ref (_ <> [ s ])
        )
  f1 <- forkAff $ sequential $
    parallel (action 10.0 startedFoo "foo") <|> parallel (action 20.0 startedBar "bar")
  f2 <- forkAff do
    traverse_ AVar.take [ startedFoo, startedBar ]
    killFiber (error "Nope") f1
    modifyRef ref (_ <> [ "done" ])
  _ <- try $ joinFiber f1
  _ <- try $ joinFiber f2
  log <- readRef ref
  pure $ Array.sort log == Array.sort [ "killedfoo", "killedbar", "done" ]

test_kill_parallel_alt_finalizer :: Aff Unit
test_kill_parallel_alt_finalizer = assert "kill/parallel/alt/finalizer" do
  ref <- newRef ""
  inFinalizer <- AVar.empty
  f1 <- forkAff $ sequential $
    parallel (delay (Milliseconds 20.0)) <|> parallel do
      bracket
        (pure unit)
        ( \_ -> do
            AVar.put unit inFinalizer
            delay (Milliseconds 40.0)
            void $ modifyRef ref (_ <> "killed")
        )
        (\_ -> never)
  f2 <- forkAff do
    AVar.take inFinalizer
    killFiber (error "Nope") f1
    modifyRef ref (_ <> "done")
  _ <- try $ joinFiber f1
  _ <- try $ joinFiber f2
  eq "killeddone" <$> readRef ref

test_fiber_map :: Aff Unit
test_fiber_map = assert "fiber/map" do
  ref <- newRef 0
  let
    mapFn a = unsafePerformEffect do
      _ <- Ref.modify (_ + 1) ref
      pure (a + 1)
  f1 <- forkAff do
    delay (Milliseconds 10.0)
    pure 10
  let
    f2 = mapFn <$> f1
  a <- joinFiber f2
  b <- joinFiber f2
  n <- readRef ref
  pure (a == 11 && b == 11 && n == 1)

test_fiber_apply :: Aff Unit
test_fiber_apply = assert "fiber/apply" do
  ref <- newRef 0
  let
    applyFn a b = unsafePerformEffect do
      _ <- Ref.modify (_ + 1) ref
      pure (a + b)
  f1 <- forkAff do
    delay (Milliseconds 10.0)
    pure 10
  f2 <- forkAff do
    delay (Milliseconds 15.0)
    pure 12
  let
    f3 = applyFn <$> f1 <*> f2
  a <- joinFiber f3
  b <- joinFiber f3
  n <- readRef ref
  pure (a == 22 && b == 22 && n == 1)

test_efffn :: Aff Unit
test_efffn = assert "efffn" do
  ref <- newRef ""
  let
    effectDelay ms = AC.fromEffectFnAff $ AC.EffectFnAff $ AC.mkEffectFn2 \ke kc -> do
      fiber <- runAff (either (AC.runEffectFn1 ke) (AC.runEffectFn1 kc)) (delay ms)
      pure $ AC.EffectFnCanceler $ AC.mkEffectFn3 \e cke ckc -> do
        runAff_ (either (AC.runEffectFn1 cke) (AC.runEffectFn1 ckc)) (killFiber e fiber)
    action = do
      effectDelay (Milliseconds 50.0)
      void $ modifyRef ref (_ <> "done")
  f1 <- forkAff action
  f2 <- forkAff action
  killFiber (error "Nope.") f2
  joinFiber f1
  delay (Milliseconds 20.0)
  eq "done" <$> readRef ref

test_parallel_stack :: Aff Unit
test_parallel_stack = assert "parallel/stack" do
  ref <- newRef 0
  parTraverse_ (modifyRef ref <<< add) (Array.replicate 100000 1)
  eq 100000 <$> readRef ref

test_par_traverse_order :: Aff Unit
test_par_traverse_order = assert "par/traverse-order" do
  -- Later indices complete first; results must still keep their index order.
  results <- parTraverse (\n -> delay (Milliseconds (10.0 - toNumber n)) $> n) (Array.range 0 9)
  pure (results == Array.range 0 9)

test_scheduler_size :: Aff Unit
test_scheduler_size = assert "scheduler" do
  ref <- newRef 0
  _ <- traverse joinFiber =<< traverse forkAff (Array.replicate 100000 (modifyRef ref (add 1)))
  eq 100000 <$> readRef ref

test_lazy :: Aff Unit
test_lazy = assert "Lazy Aff" do
  ref <- newRef 0
  fix \loop -> do
    val <- readRef ref
    if val < 10 then do
      writeRef ref (val + 1)
      loop
    else
      pure unit
  eq 10 <$> readRef ref

test_regression_return_fork :: Aff Unit
test_regression_return_fork = assert "regression/return-fork" do
  bracket
    (forkAff (pure unit))
    (const (pure unit))
    (const (pure true))

test_regression_par_apply_async_canceler :: Aff Unit
test_regression_par_apply_async_canceler = assert "regression/par-apply-async-canceler" do
  ref <- newRef ""
  let
    action1 = makeAff \_ ->
      pure $ Canceler \_ -> do
        delay (Milliseconds 10.0)
        void $ modifyRef ref (_ <> "done")

    action2 = do
      delay (Milliseconds 30.0)
      void $ modifyRef ref (_ <> "throw")
      throwError (error "Nope.")

  catchError
    (sequential (parallel action1 *> parallel action2))
    \err -> do
      val <- readRef ref
      pure (val == "throwdone" && message err == "Nope.")

test_regression_bracket_catch_cleanup :: Aff Unit
test_regression_bracket_catch_cleanup = assert "regression/bracket-catch-cleanup" do
  res :: Either Error Unit <-
    try $ bracket
      (pure unit)
      (\_ -> catchError (pure unit) (const (pure unit)))
      (\_ -> throwError (error "Nope."))
  pure $ lmap message res == Left "Nope."

test_regression_kill_sync_async :: Aff Unit
test_regression_kill_sync_async = assert "regression/kill-sync-async" do
  _ <- newRef ""
  f1 <- forkAff $ makeAff \k -> k (Left (error "Boom.")) *> mempty
  killFiber (error "Nope.") f1
  pure true

test_regression_bracket_kill_mask :: Aff Unit
test_regression_bracket_kill_mask = assert "regression/kill-bracket-mask" do
  ref <- newRef ""
  started <- AVar.empty
  let
    action s = do
      _ <- modifyRef ref (_ <> s)
      pure unit
  fiber <- forkAff do
    bracket
      do
        action "a"
        bracket
          (pure unit)
          (const (pure unit))
          (\_ -> AVar.put unit started *> delay (Milliseconds 40.0))
        action "b"
      (const (pure unit))
      (\_ -> delay (Milliseconds 40.0))
  AVar.take started
  killFiber (error "nope") fiber
  readRef ref <#> eq "ab"

test_regression_kill_empty_supervisor :: Aff Unit
test_regression_kill_empty_supervisor = assert "regression/kill-empty-supervisor" do
  f1 <- forkAff $ supervise $ delay $ Milliseconds 100.0
  let
    a = parallel $ killFiber (error "Nope.") f1 $> true
    b = parallel $ delay (Milliseconds 500.0) $> false
  sequential (a <|> b)

main :: Effect Unit
main = do
  void $ launchAff do
    test_pure
    test_bind
    test_try
    test_throw
    test_liftEffect

    test_delay
    test_fork
    test_join
    test_join_throw
    test_join_throw_sync
    test_multi_join
    test_suspend
    test_makeAff
    test_bracket
    test_bracket_nested
    test_general_bracket
    test_supervise
    test_kill
    test_kill_canceler
    test_kill_bracket
    test_kill_bracket_nested
    test_kill_general_bracket_nested
    test_kill_supervise
    test_kill_finalizer_catch
    test_kill_finalizer_bracket
    test_parallel
    test_parallel_throw
    test_kill_parallel
    test_parallel_alt
    test_parallel_alt_throw
    test_parallel_alt_sync
    test_parallel_mixed
    test_kill_parallel_alt
    test_kill_parallel_alt_finalizer
    test_lazy
    test_efffn
    test_fiber_map
    test_fiber_apply
    test_scheduler_size
    test_par_traverse_order
    test_parallel_stack
    test_regression_return_fork
    test_regression_par_apply_async_canceler
    test_regression_bracket_catch_cleanup
    test_regression_kill_sync_async
    test_regression_bracket_kill_mask
    test_regression_kill_empty_supervisor
