//! The kinds of problems that the engine's methods report.

use nemo_physical::{diagnostic_kinds, diagnostics::Count};

diagnostic_kinds! {
    /// A problem with how the engine is used, or with what a run derived.
    ///
    /// It concerns the engine's program and sources, its result cursors,
    /// the updates between runs, the derivations that a run dropped,
    /// or the remote requests of a run.
    pub enum EngineError {
        SourceUnreadable { name: String, reason: String }
            => SOURCE_UNREADABLE = 6001, error, "could not read `{name}`: {reason}",
               explain "A program source could not be read.";
        SourceTooLarge { name: String }
            => SOURCE_TOO_LARGE = 6002, error, "`{name}` is too large: the limit is 4 GiB",
               explain "A program text can be at most 4 GiB long. A source or module text \
                        given to the engine is longer.";
        NoProgram
            => NO_PROGRAM = 6005, error, "the engine has no program",
               explain "An operation needs a program, but the engine has none.";
        UnknownParameter { name: String }
            => UNKNOWN_PARAMETER = 6006, error, "the program has no parameter `${name}`",
               explain "A value was set for a parameter that the program does not declare. \
                        Only a parameter that the program itself declares with `@parameter` \
                        can be given a value this way: a parameter of a module gets its value \
                        from the `@use` of the module.",
               hint "declare the parameter with `@parameter` before setting it";
        UnusedParameterValue { name: String }
            => UNUSED_PARAMETER_VALUE = 6007, warning,
               "the program has no parameter `${name}`, so the value set for it is not used",
               explain "A value is set for a parameter that the program does not declare. \
                        The value stays set, and a later program that declares the parameter \
                        takes it. Only a parameter that the program itself declares with \
                        `@parameter` takes a value this way: a parameter of a module gets its \
                        value from the `@use` of the module.",
               hint "declare the parameter with `@parameter`, or remove its value";
        ExtensionDeclaresBase
            => EXTENSION_DECLARES_BASE = 6101, error, "an extension cannot change `@base`",
               explain "An extension declares a `@base` other than that of the engine's \
                        program. The names of the engine's program were already resolved \
                        against its base, or without one, so the extension cannot change it.",
               hint "replace the program instead";
        ExtensionRebindsPrefix
            => EXTENSION_REBINDS_PREFIX = 6102, error, "an extension cannot redefine a prefix",
               explain "An extension declares a prefix that the engine's program declares \
                        differently. The names of the engine's program were already resolved \
                        through its definition.",
               hint "replace the program instead";
        ExtensionRedefinesParameter { name: String }
            => EXTENSION_REDEFINES_PARAMETER = 6103, error,
               "an extension cannot redefine parameter `${name}`",
               explain "An extension declares a parameter that the engine's program already \
                        declares. The program's rules already use its value.",
               hint "replace the program instead";
        UnknownPredicate { predicate: String }
            => UNKNOWN_PREDICATE = 6201, error, "the program has no predicate `{predicate}`",
               explain "An operation names a predicate that the program does not have.";
        FactsWithoutInput { predicate: String }
            => FACTS_WITHOUT_INPUT = 6202, error,
               "facts are given to `{predicate}`, which the program does not declare with \
                `@input`",
               explain "Facts given to the engine from outside the program go to a predicate \
                        that the program declares with `@input`, so that the program states \
                        every source of its facts.",
               hint "declare the predicate with `@input` in the program";
        NullInFact { predicate: String }
            => NULL_IN_FACT = 6203, error, "a fact given to `{predicate}` contains a null",
               explain "A fact given to the engine contains a null. Nulls are only created \
                        by reasoning.";
        NotKeptInFull { predicate: String, missing: String }
            => NOT_KEPT_IN_FULL = 6204, error,
               "`{predicate}` is not kept in full: {missing}",
               explain "The facts of a predicate were requested, but the engine does not \
                        keep all of them.\n\n\
                        The engine leaves out the rules, facts and imports that no output \
                        needs, so the facts of a predicate that no output needs are neither \
                        read nor derived. By default, an imported predicate is kept \
                        without the columns and facts that no rule uses, and the facts of \
                        an import that the rules query at its endpoint are not kept at all. \
                        Nemo may also have rewritten the rules of a predicate so that only a \
                        part of its facts is derived.\n\n\
                        The outputs are always kept in full: the predicates the program \
                        declares `@output` or exports, or, if it declares none, those that \
                        its rules and facts define. So are the predicates that the program \
                        declares `@input`, and those that the engine is asked to keep, \
                        before the program is set or after.";
        CursorInvalidated
            => CURSOR_INVALIDATED = 6205, error,
               "the cursor's predicate changed after the cursor was opened",
               explain "A result cursor was used after the facts of its predicate changed, \
                        so the rows it has not returned yet may have changed.",
               hint "open a new cursor to read the current rows";
        DroppedDerivations { count: Count, predicate: String, kind: String }
            => DROPPED_DERIVATIONS = 2503, warning,
               "dropped {count} derivation{count:#} of `{predicate}`: {kind}",
               explain "A rule derived no fact for some matches of its body, or an import \
                        none for some rows of its resource, since an expression in the rule \
                        or in the import's `where` clause is undefined for their values, for \
                        example because it divides by zero. The message names the reason.";
        Cancelled
            => CANCELLED = 6301, error,
               "reasoning was cancelled before reaching the fixpoint",
               explain "The run was cancelled before reaching the fixpoint. The facts are \
                        consistent, and the work done so far is kept.",
               hint "reason again to continue";
        NoClient { count: Count, first: String }
            => NO_CLIENT = 6302, error,
               "the engine has no client to send {count} remote request{count:#}, one of them \
                to `{first}`",
               explain "Reasoning needs data from the network. The engine sends such \
                        requests through its client, which a build of Nemo with HTTP \
                        support has unless the application removed it. Without a client, \
                        the run stops as after a cancellation.\n\n\
                        An application can also send the requests itself: it starts the \
                        run without sending them, which returns the requests, and passes \
                        the responses to the engine.",
               hint "set a client, or send the requests yourself and pass the responses to \
                     the engine";
        WaitCancelled
            => WAIT_CANCELLED = 6303, error, "the wait for remote responses was cancelled",
               explain "A run was cancelled while the engine waited for the responses to \
                        its remote requests. The run stays suspended, with its facts \
                        consistent, and reasoning again continues it.",
               hint "reason again to continue";
        MethodSuspended { refused: String, count: Count }
            => METHOD_SUSPENDED = 6304, error,
               "{refused} is refused while a run is suspended for {count} remote \
                request{count:#}",
               explain "A run that needs data from the network is suspended from the moment \
                        it returns its requests until the engine has the responses to all of \
                        them, or until the application discards it. Meanwhile, the operations \
                        that would change the program or its facts are refused, rather than \
                        drop what the suspended run has done.",
               hint "pass the responses to the engine, or discard the suspended run";
    }
}
