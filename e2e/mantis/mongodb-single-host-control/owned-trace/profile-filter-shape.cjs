// SPDX-License-Identifier: GPL-3.0-only
// Defines only the equality and boolean expressions the owned trace installs.
const FIELDS = new Set([
    'ns', 'op', 'appName', 'command.findAndModify', 'command.update', 'command.find', 'command.comment',
    'command.autocommit',
]);

function combine(kind, children) {
    const flat = [];
    for (const child of children) {
        if (child[0] === kind) flat.push(...child.slice(1));
        else flat.push(child);
    }
    if (flat.length === 1) return flat[0];
    flat.sort((left, right) => JSON.stringify(left).localeCompare(JSON.stringify(right)));
    return [kind, ...flat];
}

function normalize(predicate) {
    if (!predicate || typeof predicate !== 'object' || Array.isArray(predicate)) {
        throw new TypeError('invalid trace profile filter');
    }
    const keys = Object.keys(predicate);
    if (!keys.length) throw new TypeError('empty trace profile filter');
    const clauses = [];
    for (const key of keys) {
        const value = predicate[key];
        if (key === '$and' || key === '$or') {
            if (!Array.isArray(value) || !value.length) throw new TypeError('invalid trace profile operator');
            clauses.push(combine(key, value.map(normalize)));
            continue;
        }
        if (!FIELDS.has(key)) throw new TypeError('unexpected trace profile field');
        const expectedType = key === 'command.autocommit' ? 'boolean' : 'string';
        if (typeof value === expectedType) {
            clauses.push(['eq', key, value]);
        } else {
            if (!value || Object.keys(value).length !== 1 || typeof value.$eq !== expectedType) {
                throw new TypeError('unsupported trace profile expression');
            }
            clauses.push(['eq', key, value.$eq]);
        }
    }
    return combine('$and', clauses);
}

function equivalentFilter(left, right) {
    if (left === null || right === null) return left === right;
    try {
        return JSON.stringify(normalize(left)) === JSON.stringify(normalize(right));
    } catch (error) {
        if (error instanceof TypeError) return false;
        throw error;
    }
}

module.exports = {equivalentFilter};
