// Lists the groups to run, or compares everything that passed with the whole required matrix.
import {readFile} from "node:fs/promises";
import {join} from "node:path";
import {demonstration, expected, fixed, groups, proof} from "./matrix.mjs";

const [command] = process.argv.slice(2);
const all = [...Object.keys(fixed), ...Object.keys(groups)].filter(group => group !== demonstration);
const forgotten = all.filter(group => !proof.includes(group));
if (forgotten.length || new Set(proof).size !== all.length) throw new Error(`groups not scheduled exactly once: ${forgotten}`);
if (command === "list") console.log(proof.join("\n"));
else {
    const required = proof.flatMap(expected);
    if (new Set(required).size !== required.length) throw new Error("two cases share a name");
    const passed = [];
    for (const group of proof) {
        const text = await readFile(join(process.env.RUNNER_TEMP, `axon-joined-${group}.json`), "utf8").catch(() => "[]");
        passed.push(...JSON.parse(text));
    }
    const missing = required.filter(name => !passed.includes(name));
    const extra = passed.filter((name, i) => !required.includes(name) || passed.indexOf(name) !== i);
    console.log(JSON.stringify({inventory: {required: required.length, passed: required.length - missing.length, missing, extra}}));
    if (missing.length || extra.length) process.exitCode = 1;
}
