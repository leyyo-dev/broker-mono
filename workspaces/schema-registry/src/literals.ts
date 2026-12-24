// The literals of the package get their FQNs here (the literal files hold only their lists):
// their texts are under these FQNs, and they are `literal` stereotypes.
import { defineLiteral } from '@leyyo/core';
import { SchemaBuildModeItems } from './schema-build-mode.ts';
import { SchemaCompatibilityItems } from './schema-compatibility.ts';
import { SchemaFormatItems } from './schema-format.ts';

defineLiteral(SchemaCompatibilityItems, 'leyyo.broker.schema.SchemaCompatibility');
defineLiteral(SchemaFormatItems, 'leyyo.broker.schema.SchemaFormat');
defineLiteral(SchemaBuildModeItems, 'leyyo.broker.schema.SchemaBuildMode');
