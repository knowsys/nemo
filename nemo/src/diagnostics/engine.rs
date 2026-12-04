//! The kinds of problems that the engine's methods report.

use nemo_physical::{diagnostic_kinds, diagnostics::Count};

diagnostic_kinds! {
    /// A problem with how the engine is used.
    ///
    /// It concerns the engine's program and sources, its result cursors,
    /// the updates between runs, or the remote requests of a method.
    pub enum EngineError {
        SourceUnreadable { name: String, reason: String }
            => SOURCE_UNREADABLE = 6001, error, "could not read `{name}`: {reason}",
               explain "A program source could not be read.";
        SourceTooLarge { name: String }
            => SOURCE_TOO_LARGE = 6002, error, "`{name}` is too large: the limit is 4 GiB",
               explain "A program text can be at most 4 GiB long.";
        NotLinked
            => NOT_LINKED = 6003, error, "the program uses modules and is not linked",
               explain "A program with a `@use` directive was loaded, extended, reloaded or \
                        checked before it was linked. Linking instantiates the modules it \
                        uses.",
               hint "call `Engine::link` on the program first";
        AlreadyLoaded
            => ALREADY_LOADED = 6004, error, "the engine already holds a program",
               explain "A program was loaded or checked in an engine that already holds \
                        one.";
        NoProgram
            => NO_PROGRAM = 6005, error, "no program is loaded",
               explain "An operation needs a loaded program, but none is loaded.";
        UnknownParameter { name: String }
            => UNKNOWN_PARAMETER = 6006, error, "the program has no parameter `${name}`",
               explain "A value was set for a parameter that the program does not declare. \
                        Only a parameter that the program itself declares with `@parameter` \
                        can be given a value this way: a parameter of a module gets its value \
                        from the `@use` of the module.",
               hint "declare the parameter with `@parameter` before setting it";
        ExtensionDeclaresBase
            => EXTENSION_DECLARES_BASE = 6101, error, "an extension cannot change `@base`",
               explain "An extension declares a `@base` other than the loaded program's. \
                        The names of the loaded program were already resolved against the \
                        old base, or without one, so the extension cannot change it.",
               hint "use `reload()` to replace the program instead";
        ExtensionRebindsPrefix
            => EXTENSION_REBINDS_PREFIX = 6102, error, "an extension cannot redefine a prefix",
               explain "An extension declares a prefix that the loaded program declared \
                        differently. Names of the loaded program were already resolved \
                        through the old definition.",
               hint "use `reload()` to replace the program instead";
        ExtensionRedefinesParameter { name: String }
            => EXTENSION_REDEFINES_PARAMETER = 6103, error,
               "an extension cannot redefine parameter `${name}`",
               explain "An extension declares a parameter that the loaded program already \
                        declares. The loaded rules already use its value.",
               hint "use `reload()` to replace the program instead";
        GivenFactsRemoved { predicate: String }
            => GIVEN_FACTS_REMOVED = 6105, warning,
               "the facts given to `{predicate}` through `import_rows` were removed, since \
                the reload derives `{predicate}` anew",
               explain "A reload derives anew the predicates whose statements changed, and \
                        every predicate if a directive such as `@parameter`, `@prefix` or \
                        `@type` changed. The facts given to such a predicate through \
                        `import_rows` cannot be carried over.",
               hint "give the facts again if they still apply";
        UnknownPredicate { predicate: String }
            => UNKNOWN_PREDICATE = 6201, error, "the program has no predicate `{predicate}`",
               explain "An operation names a predicate that the program does not have.";
        FactsWithoutInput { predicate: String }
            => FACTS_WITHOUT_INPUT = 6202, error,
               "facts are given to `{predicate}`, which the program does not declare with \
                `@input`",
               explain "Facts given through `import_rows` go to a predicate that the program \
                        declares with `@input`, so that the program states every source of \
                        its facts.",
               hint "declare the predicate with `@input` in the program";
        NullInFact { predicate: String }
            => NULL_IN_FACT = 6203, error, "a fact given to `{predicate}` contains a null",
               explain "A fact given to the engine contains a null. Nulls are only created \
                        by reasoning.";
        NotKeptInFull { predicate: String, missing: String }
            => NOT_KEPT_IN_FULL = 6204, error,
               "`{predicate}` is not kept in full: {missing}",
               explain "The facts of a predicate were requested, but the engine does not \
                        keep all of them. By default, an imported predicate is kept without \
                        the arguments and facts that no rule uses, and the facts of an \
                        import that the rules query at its endpoint are not kept at all. \
                        Nemo may also have rewritten the rules of a predicate so that only a \
                        part of its facts is derived. Predicates the program declares \
                        `@output` or exports are always kept in full, and so are those that \
                        the engine was asked to treat as outputs before loading.";
        CursorInvalidated
            => CURSOR_INVALIDATED = 6205, error,
               "the cursor's predicate changed after the cursor was opened",
               explain "A result cursor was used after the facts of its predicate changed, \
                        so its remaining rows can no longer be delivered consistently.",
               hint "open a new cursor to read the current rows";
        Cancelled
            => CANCELLED = 6301, error,
               "reasoning was cancelled before reaching the fixpoint",
               explain "The run was stopped through its cancel token before reaching the \
                        fixpoint. The facts are consistent, and the work done so far is \
                        kept.",
               hint "call `reason()` again to continue";
        NoClient { count: Count, first: String }
            => NO_CLIENT = 6302, error,
               "the engine has no client to send {count} remote request{count:#}, one of them \
                to `{first}`",
               explain "The method needs data from the network. The engine sends such \
                        requests through its client, which a build with the `http` feature \
                        has unless `set_client(None)` removed it. Without a client, the \
                        method changes nothing. The `start_*` methods send no request: they \
                        return the requests, and `resume()` takes the responses.",
               hint "set a client with `set_client`, or call the `start_*` method and pass \
                     the responses to its requests to `resume()`";
        WaitCancelled
            => WAIT_CANCELLED = 6303, error, "the wait for remote responses was cancelled",
               explain "The engine's cancel token stopped a method while its client waited \
                        for the responses to its remote requests. A load, extension or reload \
                        changes nothing. A reasoning run stays suspended, with its facts \
                        consistent, and the next `reason()` continues it.",
               hint "call the method again";
        MethodSuspended { refused: String, suspended: String, count: Count }
            => METHOD_SUSPENDED = 6304, error,
               "`{refused}` is refused while `{suspended}` is suspended for {count} remote \
                request{count:#}",
               explain "A method that needs data from the network is suspended from the moment \
                        it returns its requests, which `pending()` lists, until `resume()` \
                        completes it or `discard_pending()` discards it. Meanwhile, the methods \
                        that would change the program or its facts are refused, rather than \
                        drop what the suspended method has done.",
               hint "pass the responses to `resume()`, or call `discard_pending()`";
    }
}
