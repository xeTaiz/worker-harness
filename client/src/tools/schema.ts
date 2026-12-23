/**
 * Plain JSON Schema subset used for tool parameters. One schema object serves
 * the OMP tool registry, the MCP `inputSchema`, and local validation, which
 * runs in both hosts so they reject the same inputs.
 */

export interface JsonSchemaProperty {
  type: "string" | "integer" | "number" | "boolean" | "object" | "array";
  description?: string;
  enum?: readonly string[];
  minimum?: number;
  maximum?: number;
  minLength?: number;
  maxLength?: number;
  properties?: Record<string, JsonSchemaProperty>;
  required?: readonly string[];
  items?: JsonSchemaProperty;
  /** `false` stops omp from treating a `cwd` / `*_path` parameter as a local path. */
  "x-omp-path"?: boolean;
}

export interface ObjectSchema {
  type: "object";
  properties: Record<string, JsonSchemaProperty>;
  required: string[];
  additionalProperties: false;
}

function check(value: unknown, schema: JsonSchemaProperty, path: string): string | null {
  switch (schema.type) {
    case "string":
      if (typeof value !== "string") return `${path} must be a string`;
      if (schema.enum && !schema.enum.includes(value)) return `${path} must be one of ${schema.enum.join(", ")}`;
      if (schema.minLength !== undefined && value.length < schema.minLength) return `${path} must have at least ${schema.minLength} characters`;
      if (schema.maxLength !== undefined && value.length > schema.maxLength) return `${path} must have at most ${schema.maxLength} characters`;
      return null;
    case "integer":
    case "number":
      if (typeof value !== "number" || !Number.isFinite(value)) return `${path} must be a number`;
      if (schema.type === "integer" && !Number.isInteger(value)) return `${path} must be an integer`;
      if (schema.minimum !== undefined && value < schema.minimum) return `${path} must be >= ${schema.minimum}`;
      if (schema.maximum !== undefined && value > schema.maximum) return `${path} must be <= ${schema.maximum}`;
      return null;
    case "boolean":
      return typeof value === "boolean" ? null : `${path} must be a boolean`;
    case "array": {
      if (!Array.isArray(value)) return `${path} must be an array`;
      if (!schema.items) return null;
      for (const [index, item] of value.entries()) {
        const problem = check(item, schema.items, `${path}[${index}]`);
        if (problem) return problem;
      }
      return null;
    }
    case "object":
      return checkObject(value, schema.properties ?? {}, schema.required ?? [], path);
  }
}

function checkObject(value: unknown, properties: Record<string, JsonSchemaProperty>, required: readonly string[], path: string): string | null {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return `${path} must be an object`;
  const entries = Object.entries(value);
  for (const [key, item] of entries) {
    const property = properties[key];
    const where = path ? `${path}.${key}` : key;
    if (!property) return `unknown parameter ${where}`;
    if (item === undefined) continue;
    const problem = check(item, property, where);
    if (problem) return problem;
  }
  const present = new Set(entries.filter(([, item]) => item !== undefined).map(([key]) => key));
  const missing = required.find((key) => !present.has(key));
  return missing ? `missing required parameter ${path ? `${path}.` : ""}${missing}` : null;
}

/** Returns the first problem, or null when `value` conforms. */
export function validate(value: unknown, schema: ObjectSchema): string | null {
  return checkObject(value, schema.properties, schema.required, "");
}
