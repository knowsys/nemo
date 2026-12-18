//! The kinds of problems that module instantiation reports.

use nemo_physical::{diagnostic_kinds, diagnostics::Count};

diagnostic_kinds! {
    /// A problem with the modules that a program uses through `@use`.
    ///
    /// It concerns the modules themselves, their interfaces,
    /// or the names passed between them.
    pub enum ModuleError {
        NoSuchModule { module: String }
            => NO_SUCH_MODULE = 4001, error, "cannot find module `{module}`",
               explain "A `@use` names a module that is neither a `@module` block, nor a \
                        file, nor a text registered with the engine.\n\n\
                        The first part of a module name is looked up among the `@module` \
                        blocks around the `@use`, innermost first, and then in the directory \
                        of the file containing the `@use`: there, `lib::tc` is the file \
                        `lib/tc.rls`, or the block `tc` in `lib.rls`. Each leading `super` \
                        goes one directory up. A name of two or more parts whose first part \
                        is a module root names a module inside the root's directory instead. \
                        Every part must match its directory or file name exactly, case \
                        included.";
        ModuleUnreadable { module: String, reason: String }
            => MODULE_UNREADABLE = 4002, error, "could not read module `{module}`: {reason}",
               explain "The file of a module that a `@use` names could not be read.";
        AmbiguousRoot { root: String, local: String }
            => AMBIGUOUS_ROOT = 4003, error,
               "`{root}` is both a module root and {local}",
               explain "A module name begins with the name of a module root, and a module \
                        of the same name is in reach of the `@use` without the root: a \
                        `@module` block in the same file, or a file or a directory next to \
                        it. The name could mean a module in either.",
               hint "rename the local module, or declare the root under another name";
        LeavesRoot { module: String, root: String }
            => LEAVES_ROOT = 4004, error, "`{module}` leads out of module root `{root}`",
               explain "A module inside a module root names a module with more `super` \
                        steps than lead back to the root's directory. A root can be placed \
                        anywhere, so its modules can only name modules inside it.",
               hint "name a module outside the root through a root of its own";
        AmbiguousModule { module: String, file: String, other: String }
            => AMBIGUOUS_MODULE = 4006, error,
               "`{module}` is both a `@module` block in `{file}` and `{other}`",
               explain "A file and a directory of the same name, such as `graph.rls` and \
                        `graph/`, form one module, whose parts are the `@module` blocks of \
                        the file and the files and directories in the directory. A module \
                        name leads to a part that both define, such as a block `tc` in \
                        `graph.rls` together with `graph/tc.rls`, so it could mean either.",
               hint "rename the block, or the file or directory";
        DuplicateModule { name: String }
            => DUPLICATE_MODULE = 4007, error, "module `{name}` is defined twice",
               explain "Two `@module` blocks in the same file, or in the same block, have the \
                        same name.",
               hint "rename one of the blocks";
        NotARootName { name: String }
            => NOT_A_ROOT_NAME = 4005, error, "`{name}` cannot name a module root",
               explain "A module root is named by one plain name other than `super`, such \
                        as `shared`. A `@use` then names the module `tc.rls` in the root's \
                        directory as `shared::tc`.";
        DuplicateAlias { alias: String }
            => DUPLICATE_ALIAS = 4101, error, "alias `{alias}` is used by two `@use` directives",
               explain "Two `@use` directives have the same alias. An alias names the copy \
                        of a module that one `@use` makes. A `@use` without `as` takes the \
                        last part of the module name as its alias, so `@use lib::tc .` and \
                        `@use other::tc .` both use the alias `tc`.",
               hint "give one of them another alias with `as`, as in `@use lib::tc as t .`";
        UnknownModule { module: String }
            => UNKNOWN_MODULE = 4102, error, "no module is used under the alias `{module}`",
               explain "A qualified name (`alias::name`) refers to an alias that no `@use` \
                        directive introduces.",
               hint "refer to a module by the alias of its `@use`";
        UsedBelow { module: String }
            => USED_BELOW = 4103, error,
               "`{module}` is used here, but its `@use` comes further down this file",
               explain "A `@use` binds an input or a parameter to a name (`alias::name`) of \
                        a module whose own `@use` comes later in the same file.",
               hint "move that `@use` above this one";
        UsedInCycle { module: String }
            => USED_IN_CYCLE = 4104, error, "module `{module}` uses itself",
               explain "A module uses itself, directly or through the modules it uses.";
        PassedInCycle { module: String, name: String }
            => PASSED_IN_CYCLE = 4105, error,
               "`{module}::{name}` is passed between modules in a cycle",
               explain "A name of a module is bound as an input of another module, and so \
                        on, until a binding leads back to the first module.";
        TooDeep { limit: usize }
            => MODULES_TOO_DEEP = 4106, error,
               "modules are nested more than {limit} levels deep",
               explain "Modules use other modules in a chain longer than Nemo allows.";
        TooManyInstantiations { limit: usize }
            => TOO_MANY_INSTANTIATIONS = 4107, error,
               "the program uses more than {limit} copies of modules",
               explain "The `@use` directives of the program would make more copies of \
                        modules than a program may hold. Each `@use` makes a copy of its \
                        module, so a module that uses another one twice doubles the copies \
                        at every level.";
        NotOffered { module: String, name: String }
            => NOT_OFFERED = 4201, error, "module `{module}` does not offer `{name}`",
               explain "A qualified name asks a module for a name that the module does not \
                        offer.",
               hint "offer the name with `@output` in the module";
        OwnedName { name: String, alias: String }
            => OWNED_NAME = 4202, error,
               "`{name}` is an internal name of module `{alias}` and cannot be written directly",
               explain "A name in the program resolves to an internal name of a module \
                        that the program uses, for example through a prefix or `@base`. The \
                        names of a module can only be reached as `alias::name`, and only if \
                        the module offers them.",
               hint "write `alias::name` to use a name the module offers with `@output`";
        QualifiedUnresolvable { module: String, name: String }
            => QUALIFIED_UNRESOLVABLE = 4203, error,
               "`{module}::{name}` cannot be used here, where only a name of this file is \
                allowed",
               explain "A qualified name (`alias::name`) appears where only names of the \
                        current file are allowed.";
        InterfaceNameNotPlain { name: String }
            => INTERFACE_NAME_NOT_PLAIN = 4204, error,
               "`{name}` cannot be offered, since it is not a plain name",
               explain "A module offers a name that is not a plain name, such as an IRI or \
                        a prefixed name. Other files refer to offered names as \
                        `alias::name`, which only fits a plain name.";
        OffersUnwritten { module: String, count: Count, names: String }
            => OFFERS_UNWRITTEN = 4205, warning,
               "module `{module}` offers {count} name{count:#} that can never have facts: \
                {names}",
               explain "The `@output` of a module offers names that no rule, fact, import, \
                        or input of the module gives facts to, so they never have any.";
        DuplicateInput { predicate: String }
            => DUPLICATE_INPUT = 4301, error, "`{predicate}` is declared as an input twice",
               explain "A program declares the same `@input` twice, whether it runs on its \
                        own or as a module.";
        NoSuchInput { input: String }
            => NO_SUCH_INPUT = 4302, error, "the module has no input `{input}`",
               explain "A `@use` binds an input that the module does not declare.";
        InputBoundTwice { input: String }
            => INPUT_BOUND_TWICE = 4303, error, "input `{input}` is bound twice",
               explain "A `@use` binds the same input twice.";
        InputsUnbound { count: Count, inputs: String }
            => INPUTS_UNBOUND = 4304, error, "unbound module input{count:#}: {inputs}",
               explain "A `@use` leaves some inputs of the module unbound.",
               hint "bind every input to a predicate, as in `@use lib::tc { p: q } as a .`";
        NoSuchParameter { module: String, name: String }
            => NO_SUCH_PARAMETER = 4305, error,
               "module `{module}` has no parameter `${name}`",
               explain "A `@use` gives a value to a parameter that the module does not \
                        declare.";
        ParameterWithoutValue { module: String, name: String }
            => MODULE_PARAMETER_WITHOUT_VALUE = 4306, error,
               "parameter `${name}` of module `{module}` has no value",
               explain "A parameter of a module has no value: the module declares none, \
                        and the `@use` gives none.";
        BindingArity { predicate: String, arity: Count, input: String, declared: Count }
            => BINDING_ARITY = 4308, error,
               "`{predicate}` has {arity} argument{arity:#}, but the input `{input}` that it \
                is bound to has {declared}",
               explain "A `@use` binds an input of a module to a predicate with another \
                        number of arguments than the module gives the input.";
        BindingOutsideInput {
            predicate: String,
            column: usize,
            held: String,
            input: String,
            declared: String,
        } => BINDING_OUTSIDE_INPUT = 4309, error,
               "argument {column} of `{predicate}` may hold values of type {held}, but the \
                input `{input}` that it is bound to is declared as {declared}",
               explain "A `@use` binds an input of a module to a predicate that may hold \
                        values of other types than the module declares for the input. A \
                        module is checked on its own, for every value of the declared types \
                        of its inputs, so a predicate bound to an input must hold values of \
                        these types only. A value without a type name fits a type name that \
                        stands for its type. A value under another type name does not fit, \
                        even if both names stand for the same type.",
               hint "declare the predicate with the types of the input, writing a type name \
                     of the module with the module's alias, as in `@declare p(a::meters) .`";
    }
}
