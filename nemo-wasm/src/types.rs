//! The TypeScript declarations of the plain data that the bindings take and return.

use wasm_bindgen::prelude::*;

#[wasm_bindgen(typescript_custom_section)]
const DECLARATIONS: &str = r#"
/**
 * A Nemo value as JavaScript data.
 *
 * A string and a boolean are themselves, a double is a `number`, and an integer is a
 * `number` within ±2^53 and a `bigint` beyond. An unlabeled tuple is an array. Every other
 * value is a plain object with a `kind`. A `{kind: "double"}` is only given to the engine,
 * for a double with an integral value.
 */
export type Value =
  | string
  | boolean
  | number
  | bigint
  | Value[]
  | { kind: "iri"; value: string }
  | { kind: "lang"; text: string; language: string }
  | { kind: "float" | "double"; value: number }
  | { kind: "decimal"; lexical: string }
  | { kind: TemporalKind; lexical: string }
  | { kind: "literal"; lexical: string; datatype: string }
  | { kind: "null"; id: string }
  | { kind: "tuple"; label: string; elements: Value[] }
  | { kind: "map"; label?: string; pairs: [Value, Value][] };

/**
 * The kind of a dateTime, a date, a time and a duration, which is the name of its type as
 * `argumentTypes` writes it.
 */
export type TemporalKind =
  | "datetime"
  | "date"
  | "time"
  | "duration"
  | "daytimeduration"
  | "yearmonthduration";

/**
 * What a part of a value written in Nemo syntax is in the value that it belongs to:
 * - `"content"`: what the value is written as, apart from the other roles: an IRI, a number,
 *   a boolean, a null, a string in its quotes, or the lexical form of a typed literal in its
 *   quotes;
 * - `"language"`: the language tag of a language-tagged string, with its `@`;
 * - `"datatype"`: the datatype of a typed literal;
 * - `"label"`: the name before the bracket of a tuple or a map;
 * - `"punctuation"`: the brackets, commas and colons of a tuple or a map, and the `^^`
 *   before a datatype.
 */
export type TermPartRole = "content" | "language" | "datatype" | "label" | "punctuation";

/**
 * The name of the type of one value, as `argumentTypes` writes the type of a column that
 * holds only such values.
 */
export type ValueType =
  | "iri"
  | "string"
  | "langstring"
  | "bool"
  | "int"
  | "decimal"
  | "float"
  | "double"
  | TemporalKind
  | "tuple"
  | "map"
  | "null"
  | "other literal";

/**
 * A part of a value written in Nemo syntax: its role in the value that it belongs to,
 * the type of that value, its text as written, and the IRI that it names if it is the
 * content of an IRI, a label or a datatype.
 *
 * A part of an element of a tuple or a map belongs to the element: in `stop("Hbf", 1)`,
 * `stop` is the label of a tuple, and `"Hbf"` is the content of a string.
 */
export interface TermPart {
  role: TermPartRole;
  type: ValueType;
  text: string;
  iri?: string;
}

/** A form in which `readRows` returns the values of a row. */
export type RowForm = "values" | "terms" | "parts";

/** The values of a row in each form. */
export interface RowValues {
  values: Value[];
  terms: string[];
  parts: TermPart[][];
}

/**
 * A row that `readRows` returns: its entry id, the number by which the explanation view's
 * queries select the row, and its values in the forms `F`.
 */
export type Row<F extends RowForm = RowForm> = { entryId: number } & Pick<RowValues, F>;

export interface NemoEngine {
  /**
   * Returns the next `limit` rows of a cursor, or all that are left if they are fewer,
   * which is an empty array once all rows have been read.
   *
   * Without a limit, it returns up to 65536 rows.
   * A row has its values in the forms that `forms` names:
   * - `"values"`: converted to JavaScript values;
   * - `"terms"`: each in Nemo syntax, as one string;
   * - `"parts"`: each as the parts of its Nemo syntax, with each IRI abbreviated by the
   *   program's `@prefix` and `@base` declarations. The texts of a value's parts,
   *   one after the other, are a term that the program reads back as the value, unless the
   *   value contains a null.
   *
   * Without `forms`, a row has its `values` and `terms`.
   * Throws for a form of another name.
   */
  readRows<F extends RowForm = "values" | "terms">(
    cursor: NemoCursor,
    limit?: number | null,
    forms?: F[],
  ): Row<F>[];
}

/**
 * A range of a source text. Lines and columns count from 1, and columns count UTF-16 code
 * units, as the strings of JavaScript do. `endColumn` is just after the range.
 */
export interface SourceRange {
  source: string;
  line: number;
  column: number;
  endLine: number;
  endColumn: number;
  lineText: string;
}

/** A label of a diagnostic. An empty message means that the label only marks its range. */
export interface DiagnosticLabel {
  message: string;
  range?: SourceRange;
}

/**
 * An error or a warning. Its `fields` are the named values of its message, such as the
 * `resource` or the `predicate` that it is about. Messages, notes and hints write code
 * between backticks.
 */
export interface Diagnostic {
  code: string;
  severity: "error" | "warning";
  message: string;
  fields: Record<string, string>;
  labels: DiagnosticLabel[];
  notes: string[];
  hints: string[];
  rendered: string;
}

/** An error that a method throws for a problem of a program or of its data. */
export interface NemoError extends Error {
  diagnostics?: Diagnostic[];
}

/**
 * The name of a format in which `exportPredicate` writes a predicate, as an `@export`
 * names it.
 */
export type ExportFormat =
  | "csv"
  | "tsv"
  | "json"
  | "jsonl"
  | "ntriples"
  | "nquads"
  | "turtle"
  | "trig"
  | "rdfxml";

/** The role of a predicate: where its facts come from. */
export type PredicateRole = "intensional" | "extensional" | "both";

/** A request for data from the network that suspended reasoning waits for. */
export interface PendingRequest {
  id: bigint;
  url: string;
  method: string;
  headers: [string, string][];
  accept: string | null;
  parameters: [string, string][];
  form: [string, string][] | null;
}

/** The response to a pending request, or the failure to get one, as `resume` takes it. */
export type RequestResponse =
  | { id: bigint | number; body: Uint8Array | string }
  | { id: bigint | number; status?: number | null; message: string; partial?: boolean };

/** Where a statement is written. `line` and `column` count from 1, in characters. */
export interface SourceLocation {
  file: string;
  start: number;
  end: number;
  line: number;
  column: number;
}

/** A statement of the program as written. */
export interface WrittenStatement {
  text: string;
  source?: SourceLocation;
}

/** A rule of the program as written, as `writtenRule` returns it. */
export interface WrittenRule {
  rule: number;
  text: string;
  name?: string;
  source?: SourceLocation;
  instances?: WrittenStatement[];
}

/** The number of evaluation errors of one kind. */
export interface EvaluationErrorCount {
  kind: string;
  count: number;
}
"#;
