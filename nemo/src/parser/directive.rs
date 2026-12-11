//! Parsing directives, with one function per kind of directive.
//!
//! The function of one kind parses what follows the directive's name,
//! and leaves the span to [directive](Parser::directive).

mod import;
mod types;

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    diagnostics::ParseError,
    model::{
        BaseDirective, DeclareDirective, DefineDirective, Directive, ExternDirective, Identifier,
        InputDirective, OutputDirective, ParameterDirective, PrefixDirective, TypeDirective,
        UseDirective, Variable, VariableKind,
    },
    parser::{DIRECTIVE_NAMES, cursor::Parser, lexer::TokenKind},
};

impl Parser<'_> {
    /// Parses one directive, through its terminating ` .`.
    pub(super) fn directive(&mut self) -> Result<Directive, Diagnostic> {
        let start = self.peek_span();
        let token = self.expect(&TokenKind::At, "a directive")?;
        let name = self.marked_text(&token);
        // Only a listed name is a directive, so a directive cannot be missing from the list
        // that editors offer.
        if !DIRECTIVE_NAMES.contains(&name) {
            return Err(ParseError::UnknownDirective {
                name: name.to_owned(),
            }
            .at(Some(token.span)));
        }
        let mut directive = match name {
            "base" => Directive::Base(self.base_directive()?),
            "prefix" => Directive::Prefix(self.prefix_directive()?),
            "import" => Directive::Import(self.import_directive()?),
            "export" => Directive::Export(self.export_directive()?),
            "output" => Directive::Output(self.output_directive()?),
            "declare" => Directive::Declare(self.declare_directive()?),
            "type" => Directive::Type(self.type_directive()?),
            "parameter" => Directive::Parameter(self.parameter_directive()?),
            "input" => Directive::Input(self.input_directive()?),
            "use" => Directive::Use(self.use_directive()?),
            "define" => Directive::Define(self.define_directive()?),
            "extern" => Directive::Extern(self.extern_directive()?),
            unknown => {
                return Err(ParseError::UnknownDirective {
                    name: unknown.to_owned(),
                }
                .at(Some(token.span)));
            }
        };
        self.expect(&TokenKind::Dot, "`.` at the end of the directive")?;
        directive.set_span(Some(self.span_from(start)));
        Ok(directive)
    }

    /// Parses `@base <iri>`.
    fn base_directive(&mut self) -> Result<BaseDirective, Diagnostic> {
        let iri = self.expect(&TokenKind::Iri, "the base IRI in angle brackets")?;

        Ok(BaseDirective {
            iri: self.iri_text(&iri).into_owned(),
            span: None,
        })
    }

    /// Parses `@prefix name: <iri>`.
    ///
    /// `@prefix : <iri>` declares the empty prefix.
    /// The name `_` is refused, since `_:` begins a blank node.
    fn prefix_directive(&mut self) -> Result<PrefixDirective, Diagnostic> {
        let prefix = match self.eat(&TokenKind::Ident) {
            Some(prefix) => {
                let text = self.text(&prefix).to_owned();
                if text == "_" {
                    return Err(ParseError::BlankNodePrefix.at(Some(prefix.span)));
                }

                self.expect(&TokenKind::Colon, "`:` after the prefix")?;
                text
            }
            None => {
                self.expect(&TokenKind::Colon, "the declared prefix")?;
                String::new()
            }
        };
        let iri = self.expect(&TokenKind::Iri, "the expanded IRI in angle brackets")?;

        Ok(PrefixDirective {
            prefix,
            iri: self.iri_text(&iri).into_owned(),
            span: None,
        })
    }

    /// Parses `@output predicate, …`.
    fn output_directive(&mut self) -> Result<OutputDirective, Diagnostic> {
        Ok(OutputDirective {
            predicates: self.separated(Self::identifier)?,
            span: None,
        })
    }

    /// Parses `@declare predicate(column, …)`.
    fn declare_directive(&mut self) -> Result<DeclareDirective, Diagnostic> {
        let predicate = self.identifier()?;
        self.expect(
            &TokenKind::ParenOpen,
            "`(` opening the argument declarations",
        )?;
        let columns = self.columns("`)` closing the argument declarations")?;

        Ok(DeclareDirective {
            predicate,
            columns,
            span: None,
        })
    }

    /// Parses `@type name = type`, which gives a type name to the values of a type,
    /// as in `@type list = nil() | cons(int, list) .`.
    fn type_directive(&mut self) -> Result<TypeDirective, Diagnostic> {
        let name = self.name("a type name")?;
        self.expect(&TokenKind::Equal, "`=` after the type name")?;

        Ok(TypeDirective {
            name: Identifier::bare(name),
            definition: self.type_expression()?,
            span: None,
        })
    }

    /// Parses `@parameter $name`, with an optional `: type` and an optional `= value`.
    fn parameter_directive(&mut self) -> Result<ParameterDirective, Diagnostic> {
        let name = self.expect_variable(VariableKind::Global, "a parameter like `$threshold`")?;
        let datatype = self.after(&TokenKind::Colon, Self::type_expression)?;
        let value = self.after(&TokenKind::Equal, Self::term)?;

        Ok(ParameterDirective {
            variable: Variable::global(name),
            datatype,
            value,
            span: None,
        })
    }

    /// Parses `@input predicate`, with optional column declarations.
    fn input_directive(&mut self) -> Result<InputDirective, Diagnostic> {
        let predicate = self.identifier()?;
        let columns = self.after(&TokenKind::ParenOpen, |parser| {
            parser.columns("`)` closing the input's arguments")
        })?;

        Ok(InputDirective {
            predicate,
            columns,
            span: None,
        })
    }

    /// Parses `@use lib::tc { input: actual, $x: value, … } as alias`.
    ///
    /// The bindings and the `as alias` are optional.
    /// Without `as`, the alias is the last part of the module name.
    fn use_directive(&mut self) -> Result<UseDirective, Diagnostic> {
        let module = self.module_name()?;
        let mut bindings = Vec::new();
        let mut values = Vec::new();
        if self.eat(&TokenKind::BraceOpen).is_some() {
            self.list(
                &TokenKind::BraceClose,
                "`}` closing the bindings",
                |parser| {
                    // The `$` distinguishes a parameter binding from an input binding.
                    if let Some(name) = parser.eat_variable(VariableKind::Global) {
                        parser.separator("`:` binding the parameter", None)?;
                        values.push((name, parser.term()?));
                    } else {
                        let input = match parser.label() {
                            Some(name) => Identifier::Bare(parser.text(&name).to_owned()),
                            None => {
                                let tight = parser.tight_name();
                                let input = parser.identifier()?;
                                parser.separator("`:` binding the input", tight)?;
                                input
                            }
                        };
                        bindings.push((input, parser.identifier()?));
                    }

                    Ok(())
                },
            )?;
        }

        let alias = if self.at_word("as") {
            self.advance();
            self.name("the module alias")?
        } else if self.at(&TokenKind::Ident) {
            return Err(self.unexpected("`as` or `.`"));
        } else {
            module
                .segments
                .last()
                .expect("a parsed module name ends with a name")
                .clone()
        };

        Ok(UseDirective {
            module,
            bindings,
            values,
            alias,
            span: None,
        })
    }

    /// Parses `@define name(?parameter, …) = expression`.
    fn define_directive(&mut self) -> Result<DefineDirective, Diagnostic> {
        let name = self.identifier()?;
        self.expect(&TokenKind::ParenOpen, "`(` opening the parameter list")?;
        let parameters = self.list(
            &TokenKind::ParenClose,
            "`)` closing the parameter list",
            |parser| parser.variable("a parameter variable"),
        )?;
        self.expect(&TokenKind::Equal, "`=` before the defining expression")?;
        let body = self.term()?;

        Ok(DefineDirective {
            name,
            parameters,
            body,
            span: None,
        })
    }

    /// Parses `@extern name(type, …) -> type`.
    fn extern_directive(&mut self) -> Result<ExternDirective, Diagnostic> {
        let name = self.identifier()?;
        self.expect(&TokenKind::ParenOpen, "`(` opening the parameter types")?;
        let parameters = self.list(
            &TokenKind::ParenClose,
            "`)` closing the parameter types",
            Self::type_expression,
        )?;
        self.expect(&TokenKind::ArrowRight, "`->` before the result type")?;
        let result = self.type_expression()?;

        Ok(ExternDirective {
            name,
            parameters,
            result,
            span: None,
        })
    }
}
