# ADR 1: Item layout and the checker

Status: accepted.

Context: Fabric stores each item as a folder in Git. The page https://learn.microsoft.com/en-us/fabric/cicd/git-integration/source-code-format (not checked again) describes the `.platform` file (version 2: `config.logicalId`, `metadata.type`, `metadata.displayName`), says the `type` field is case sensitive, and says a version 2 folder holds `.platform` and not `item.metadata.json` or `item.config.json`. The page https://learn.microsoft.com/en-us/fabric/cicd/git-integration/git-integration-process (not checked again) gives a limit of 250 characters for the full path of a file and 25 MB for a file. The file names for notebooks, Eventhouse and KQL database come from https://learn.microsoft.com/en-us/fabric/data-engineering/notebook-source-control-deployment (not checked again) and https://learn.microsoft.com/en-us/fabric/real-time-intelligence/git-eventhouse-kql-database (not checked again).

Options: trust the portal and check nothing; check only the JSON of `.platform`; check the whole folder tree with `ledgerfabric.items.check_workspace`.

Decision: check the whole tree. The checker returns a sorted list of `Problem(path, rule, message)` and never raises on a bad file system entry. Rules: folder is `{displayName}.{type}`, type is known and spelled exactly, `.platform` is a UTF-8 JSON object without duplicate keys, the fields above exist, `logicalId` is a GUID and unique in the workspace (compared in lower case), no legacy metadata files, the required files of the type exist, no path over 250 characters (counted from the workspace folder, in characters), no file over 25 MB (25 times 1024 times 1024 bytes), links are reported and not followed. Each notebook source `notebook-content.py` binds a lakehouse and an environment of the folder in its first `META` block, see [ADR 17](0017-notebook-bindings.md).

Limits: the Warehouse folder layout is shown only as a screenshot on the Learn page, so the checker asks only for `.platform` and one `.sql` file. The `$schema` value is checked only for the prefix `https://developer.microsoft.com/json-schemas/fabric/`, because the example on the page and the schema URL in the items here differ in the path. Folders inside the workspace folder (a folder that holds items) are not supported and are reported. A real export is needed to confirm these choices, and no real export has been used.

Consequence: a test per rule uses a broken fixture, and a property test checks that renaming a folder without its displayName, or copying a logicalId, is always reported.
