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
               explain "A program text can be at most 4 GiB long. A source or module text \
                        given to the engine is longer.";
        NotLinked
            => NOT_LINKED = 6003, error, "the program uses modules and is not linked",
               explain "A program with a `@use` directive or a `@module` block was loaded, \
                        extended, replaced or checked before it was linked. Linking reads \
                        the modules that the program uses and makes them part of it, and \
                        removes the blocks, whose modules become part of the program only \
                        where a `@use` names them.",
               hint "link the program first";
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
               hint "replace the loaded program instead";
        ExtensionRebindsPrefix
            => EXTENSION_REBINDS_PREFIX = 6102, error, "an extension cannot redefine a prefix",
               explain "An extension declares a prefix that the loaded program declared \
                        differently. Names of the loaded program were already resolved \
                        through the old definition.",
               hint "replace the loaded program instead";
        ExtensionRedefinesParameter { name: String }
            => EXTENSION_REDEFINES_PARAMETER = 6103, error,
               "an extension cannot redefine parameter `${name}`",
               explain "An extension declares a parameter that the loaded program already \
                        declares. The loaded rules already use its value.",
               hint "replace the loaded program instead";
        GivenFactsRemoved { predicate: String }
            => GIVEN_FACTS_REMOVED = 6105, warning,
               "the facts given to the input `{predicate}` from outside the program were \
                removed, since the replacement derives `{predicate}` anew",
               explain "A replacement derives anew the predicates that lost a fact, an import or \
                        their `@input`, or whose declaration changed, and every predicate if \
                        a directive such as `@parameter`, `@prefix` or `@type` changed. The \
                        facts that such a predicate was given from outside the program \
                        cannot be carried over.",
               hint "give the facts again if they still apply";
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
                        loaded nor derived. By default, an imported predicate is kept \
                        without the columns and facts that no rule uses, and the facts of \
                        an import that the rules query at its endpoint are not kept at all. \
                        Nemo may also have rewritten the rules of a predicate so that only a \
                        part of its facts is derived.\n\n\
                        The outputs are always kept in full: the predicates the program \
                        declares `@output` or exports, or, if it declares none, those that \
                        its rules and facts define. So are the predicates that the program \
                        declares `@input`, and those that the engine is asked to keep, \
                        before the program is loaded or after.";
        CursorInvalidated
            => CURSOR_INVALIDATED = 6205, error,
               "the cursor's predicate changed after the cursor was opened",
               explain "A result cursor was used after the facts of its predicate changed, \
                        so its remaining rows can no longer be delivered consistently.",
               hint "open a new cursor to read the current rows";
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
               explain "The method needs data from the network. The engine sends such \
                        requests through its client, which a build of Nemo with HTTP \
                        support has unless the application removed it. Without a client, \
                        the method changes nothing.\n\n\
                        An application can also send the requests itself: it starts the \
                        method without sending them, which returns the requests, and passes \
                        the responses to the engine.",
               hint "set a client, or send the requests yourself and pass the responses to \
                     the engine";
        WaitCancelled
            => WAIT_CANCELLED = 6303, error, "the wait for remote responses was cancelled",
               explain "A method was cancelled while the engine waited for the responses to \
                        its remote requests. A load, extension or replacement changes nothing. A \
                        reasoning run stays suspended, with its facts consistent, and \
                        reasoning again continues it.",
               hint "repeat what was cancelled";
        MethodSuspended { refused: String, suspended: String, count: Count }
            => METHOD_SUSPENDED = 6304, error,
               "{refused} is refused while {suspended} is suspended for {count} remote \
                request{count:#}",
               explain "A method that needs data from the network is suspended from the moment \
                        it returns its requests until the engine has the responses to all of \
                        them, or until the application discards it. Meanwhile, the methods \
                        that would change the program or its facts are refused, rather than \
                        drop what the suspended method has done.",
               hint "pass the responses to the engine, or discard the suspended method";
    }
}
