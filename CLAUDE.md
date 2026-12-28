# Notes for Claude

## Line endings

Source files in this repository are stored and checked out with CRLF line endings, and most start with a UTF-8 BOM. The exceptions are `.gitignore`, `LICENSE.md` and `src/JellyfinMPCShim.Cli/.gitignore`, which are LF; leave them as they are. There is no `.gitattributes`, and Git for Windows sets `core.autocrlf=input` system-wide, so nothing normalizes line endings for you.

- Edit files with the Edit or Write tool, not with `sed -i` or `perl -i` from Git Bash. Those rewrote whole files to LF here (commits 40123b4 and the README edit before c4f7a63), which made every line show as changed.
- Write new files with CRLF, as `MpcConnection.cs` is.
- Before committing, run `git diff --stat`. A small change that shows hundreds of changed lines means the line endings changed.
- To fix a file, convert it back to CRLF (keep its BOM), then stage and commit it with `git -c core.autocrlf=false add` / `commit`, so `input` does not turn it back into LF. `git ls-files --eol` shows what each file is stored as.
