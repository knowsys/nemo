//! The `--param` settings: parameter values given on the command line.

use std::borrow::Cow;

use nemo::{
    codes::PARAMETER_WITHOUT_VALUE,
    engine::Engine,
    model::{Directive, SourceId, Statement},
    parser::ends_with_terminator,
};
use nemo_physical::diagnostics::Diagnostic;

use crate::{error::CliError, run::Run};

/// Returns a diagnostic with the hint that fits the command line.
///
/// The engine's hints name no option, since its other frontends have none.
/// On the command line, a parameter without a value gets one from `--param`,
/// so the hint of [PARAMETER_WITHOUT_VALUE] names that option.
pub(super) fn with_option_hint(diagnostic: &Diagnostic) -> Cow<'_, Diagnostic> {
    if diagnostic.code() != PARAMETER_WITHOUT_VALUE {
        return Cow::Borrowed(diagnostic);
    }

    let name = diagnostic.field("name").unwrap_or("name");
    Cow::Owned(
        diagnostic
            .clone()
            .without_hints()
            .with_hint(format!("give it a value with `--param {name}=value`")),
    )
}

/// A `--param name=value` setting, registered as a source of its own.
///
/// The source contains the declaration `@parameter $name = value .`,
/// so that a diagnostic about a bad value points into the setting.
#[derive(Debug)]
pub(super) struct Parameter {
    /// The setting as it was written, for error messages.
    setting: String,
    /// The parameter's name, without the `$`.
    name: String,
    /// The registered source that contains the declaration.
    file: SourceId,
}

/// Returns the diagnostic for a `--param` setting that is not one parameter name
/// with one term as its value.
fn malformed_setting(setting: &str) -> Diagnostic {
    CliError::InvalidSetting {
        setting: setting.to_owned(),
    }
    .diagnostic()
}

impl Run<'_> {
    /// Registers a `name=value` setting as a source that contains the matching `@parameter`
    /// declaration.
    ///
    /// The name may be written with its `$`, as in the program.
    /// Fails for a setting without `=` or without a name.
    pub(super) fn parameter(
        &self,
        engine: &mut Engine,
        setting: &str,
    ) -> Result<Parameter, Diagnostic> {
        let Some((name, value)) = setting.split_once('=') else {
            return Err(malformed_setting(setting));
        };
        let name = name.trim();
        let name = name.strip_prefix('$').unwrap_or(name);
        if name.is_empty() {
            return Err(malformed_setting(setting));
        }

        let mut declaration = format!("@parameter ${name} = {value} .");

        // A comment at the end of the value hides the declaration's ` .`,
        // which then goes on a line of its own.
        if !ends_with_terminator(&declaration) {
            declaration = format!("@parameter ${name} = {value}\n.");
        }

        let file = engine.register_source(format!("--param {name}"), declaration)?;
        Ok(Parameter {
            setting: setting.to_string(),
            name: name.to_string(),
            file,
        })
    }

    /// Sets the engine's value of `parameter` to the value from the command line,
    /// which setting the program gives the program's declaration of the parameter.
    ///
    /// The value is parsed as part of the registered declaration, so it must be one term,
    /// and a diagnostic about it points into the setting.
    /// Fails with every diagnostic of the parse for a setting that does not parse,
    /// with a malformed setting for one that is not one declaration of the named parameter,
    /// and with the errors of the engine's program with the value.
    pub(super) fn supply(
        &self,
        engine: &mut Engine,
        parameter: &Parameter,
    ) -> Result<(), Vec<Diagnostic>> {
        let (parsed, diagnostics) = engine.parse_source(parameter.file);
        if !diagnostics.is_empty() {
            return Err(diagnostics);
        }
        // The setting must parse as exactly one declaration of the named parameter, with a
        // value. Anything else, such as a name that is not a valid name or a value followed
        // by further statements, is a malformed setting.
        let value = match <[Statement; 1]>::try_from(parsed.statements) {
            Ok([Statement::Directive(Directive::Parameter(directive))])
                if directive.variable.name == parameter.name =>
            {
                directive.value
            }
            _ => None,
        };
        let Some(value) = value else {
            return Err(vec![malformed_setting(&parameter.setting)]);
        };
        engine.set_parameter(&parameter.name, value)
    }

    /// Gives the engine the value of every setting in `parameters` (see [supply](Self::supply)),
    /// and fails with the errors of all the settings that it refuses.
    ///
    /// A refused setting leaves the engine as it was, so the settings after it are still given.
    pub(super) fn supply_all(
        &self,
        engine: &mut Engine,
        parameters: &[Parameter],
    ) -> Result<(), Vec<Diagnostic>> {
        let refused: Vec<Diagnostic> = parameters
            .iter()
            .filter_map(|parameter| self.supply(engine, parameter).err())
            .flatten()
            .collect();
        if refused.is_empty() {
            Ok(())
        } else {
            Err(refused)
        }
    }
}
