use std::{io::ErrorKind, rc::Rc};

use nanocode_code_mode::{
    Tool, ToolContext, ToolDefinition, ToolInput, ToolOutput, ToolResult,
    embedded::{HostFuture, NODE_WORKSPACE_TOOL},
};
use nanocode_shell::{FileSystem, Kind, Remove, Write};
use nanocode_sys::base64::STANDARD;
use serde_json::{Value, json};

use crate::Workspace;

/// What a cell's `node:fs` asks of the workspace it runs in, answered from a [`Workspace`] whose cells start in
/// `cwd`. Give it to `ToolsBuilder::node_workspace`.
pub struct NodeWorkspace {
    files: Workspace,
    cwd: String,
}

impl NodeWorkspace {
    #[must_use]
    pub fn new(files: Workspace, cwd: impl Into<String>) -> Self {
        Self {
            files,
            cwd: cwd.into(),
        }
    }
}

impl Tool for NodeWorkspace {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition::function(
            NODE_WORKSPACE_TOOL,
            "reads and writes your workspace, the same files your file tools do",
            json!({ "type": "object" }),
        )
    }

    fn execute<'life0, 'life1, 'async_trait>(
        &'life0 self,
        input: ToolInput,
        _context: ToolContext<'life1>,
    ) -> HostFuture<'async_trait, ToolResult>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let request: Value = input.decode_json()?;
            if request["op"] == "info" {
                let env = json!({ "HOME": self.cwd, "PWD": self.cwd });
                let info = json!({ "cwd": self.cwd, "env": env, "append": true, "stat": true });
                return Ok(ToolOutput::from_json(info, true));
            }
            Ok(match self.files.node(request).await {
                Ok(answer) => ToolOutput::from_json(answer, true),
                Err(error) => ToolOutput::error(error),
            })
        })
    }
}

/// Answers one request a cell's `node:fs` makes of its workspace (all but `info`; the protocol is in
/// code-mode-engine's `node/host.mjs`) over `files`. A file longer than `read_max` is not read.
pub async fn answer(
    files: &Rc<dyn FileSystem>,
    read_max: u64,
    request: &Value,
) -> Result<Value, String> {
    let field = |name: &str| request[name].as_str().unwrap_or_default();
    let path = field("path");
    let failed = |error: std::io::Error| format!("{path}: {error}");
    let data = || STANDARD.decode(field("data")).map_err(|e| e.to_string());
    let at = path.as_bytes();
    let done = match field("op") {
        op @ ("read" | "stat") => {
            return match files.stat(at, true).get().await {
                // A workspace starts without the temporary directory every Node program counts on.
                Err(error) if error.kind() == ErrorKind::NotFound => {
                    Ok(json!({ "kind": if at == TMP { "dir" } else { "none" } }))
                }
                Err(error) => Err(failed(error)),
                Ok(stat) if stat.kind == Kind::Dir => Ok(json!({ "kind": "dir" })),
                Ok(stat) if op == "stat" => Ok(json!({ "kind": "file", "size": stat.size })),
                Ok(_) => {
                    let bytes = files.read(at, read_max).get().await.map_err(failed)?;
                    Ok(json!({ "kind": "file", "path": path, "data": STANDARD.encode(&bytes) }))
                }
            };
        }
        "list" => {
            let names = match files.list(at).get().await {
                Err(error) if error.kind() == ErrorKind::NotFound && at == TMP => Vec::new(),
                names => names.map_err(failed)?,
            };
            let mut entries = Vec::with_capacity(names.len());
            for name in names {
                // A link to nothing is listed as the file it is not.
                let kind = match files.stat(&under(at, &name), true).get().await {
                    Ok(stat) if stat.kind == Kind::Dir => "dir",
                    _ => "file",
                };
                entries.push(json!([String::from_utf8_lossy(&name), kind]));
            }
            return Ok(json!({ "entries": entries }));
        }
        op @ ("write" | "append") => {
            let data = data()?;
            if at.starts_with(b"/tmp/") {
                mkdir_all(files, TMP).await.map_err(failed)?;
            }
            let how = match op {
                "append" => Write::Append,
                _ => Write::Replace,
            };
            files.write(at, &data, how).get().await
        }
        "mkdir" => mkdir_all(files, at).await,
        "remove" => remove_all(files, at).await,
        "rename" => {
            let (from, to) = (field("from"), field("to"));
            let moved = files.rename(from.as_bytes(), to.as_bytes()).get().await;
            return moved
                .map(|()| json!({}))
                .map_err(|error| format!("{from} -> {to}: {error}"));
        }
        op => return Err(format!("no workspace op {op}")),
    };
    done.map(|()| json!({})).map_err(failed)
}

const TMP: &[u8] = b"/tmp";

/// Makes path and every directory above it that is missing.
async fn mkdir_all(files: &Rc<dyn FileSystem>, path: &[u8]) -> std::io::Result<()> {
    let mut at = Vec::with_capacity(path.len());
    for part in path
        .split(|&byte| byte == b'/')
        .filter(|part| !part.is_empty())
    {
        at.push(b'/');
        at.extend_from_slice(part);
        match files.stat(&at, true).get().await {
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {
                files.mkdir(&at, 0o755).get().await?;
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

fn under(dir: &[u8], name: &[u8]) -> Vec<u8> {
    let mut path = dir.to_vec();
    if !path.ends_with(b"/") {
        path.push(b'/');
    }
    path.extend_from_slice(name);
    path
}

/// Removes path and everything under it; a missing path is fine.
async fn remove_all(files: &Rc<dyn FileSystem>, path: &[u8]) -> std::io::Result<()> {
    let mut stack = vec![(path.to_vec(), false)];
    while let Some((at, listed)) = stack.pop() {
        let stat = match files.stat(&at, false).get().await {
            Ok(stat) => stat,
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if stat.kind != Kind::Dir {
            files.remove(&at, Remove::File).get().await?;
        } else if listed {
            files.remove(&at, Remove::Dir).get().await?;
        } else {
            let names = files.list(&at).get().await?;
            stack.push((at.clone(), true));
            stack.extend(names.iter().map(|name| (under(&at, name), false)));
        }
    }
    Ok(())
}
