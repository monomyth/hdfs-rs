//! `-help` and `-usage` text for the implemented `hdfs dfs` verbs.

pub struct CommandHelp {
    pub name: &'static str,
    pub usage: &'static str,
    pub description: &'static str,
}

pub const COMMANDS: &[CommandHelp] = &[
    CommandHelp {
        name: "appendToFile",
        usage: "-appendToFile [-n] <localsrc> ... <dst>",
        description: "Append local files to a remote file. `-` reads stdin. `-n` starts a new block.",
    },
    CommandHelp {
        name: "cat",
        usage: "-cat <src> ...",
        description: "Print the contents of the named files.",
    },
    CommandHelp {
        name: "checksum",
        usage: "-checksum [-v] <src> ...",
        description: "Print the Hadoop MD5MD5CRC file checksum. `-v` also prints the block size.",
    },
    CommandHelp {
        name: "chgrp",
        usage: "-chgrp [-R] <group> <path> ...",
        description: "Change the group of files.",
    },
    CommandHelp {
        name: "chmod",
        usage: "-chmod [-R] <mode> <path> ...",
        description: "Change the permissions of files.",
    },
    CommandHelp {
        name: "chown",
        usage: "-chown [-R] [owner][:group] <path> ...",
        description: "Change the owner of files.",
    },
    CommandHelp {
        name: "getfacl",
        usage: "-getfacl [-R] <path> ...",
        description: "Displays the Access Control Lists (ACLs) of files and directories.",
    },
    CommandHelp {
        name: "setfacl",
        usage: "-setfacl [-R] [{-b|-k} {-m|-x <acl_spec>} <path>]|[--set <acl_spec> <path>]",
        description: "Sets Access Control Lists (ACLs) of files and directories.",
    },
    CommandHelp {
        name: "getfattr",
        usage: "-getfattr [-R] {-n name | -d} [-e en] <path>",
        description: "Displays the extended attribute names and values for a file or directory.",
    },
    CommandHelp {
        name: "setfattr",
        usage: "-setfattr {-n name [-v value] | -x name} <path>",
        description: "Sets an extended attribute name and value for a file or directory.",
    },
    CommandHelp {
        name: "concat",
        usage: "-concat <target> <src> ...",
        description: "Concatenate source files into an existing target in the same directory.",
    },
    CommandHelp {
        name: "copyFromLocal",
        usage: "-copyFromLocal [-f] [-p] <localsrc> ... <dst>",
        description: "Copy local files into HDFS. Identical to `-put`.",
    },
    CommandHelp {
        name: "copyToLocal",
        usage: "-copyToLocal [-f] [-p] <src> ... <localdst>",
        description: "Copy HDFS files to the local filesystem. Identical to `-get`.",
    },
    CommandHelp {
        name: "count",
        usage: "-count [-q] [-h] [-v] [-u] [-x] <path> ...",
        description: "Count directories, files, and bytes. `-u` prints quota usage only. `-x` is accepted and ignored because snapshots are not served.",
    },
    CommandHelp {
        name: "cp",
        usage: "-cp [-f] [-p] [-d] <src> ... <dst>",
        description: "Copy files in HDFS. `-p` preserves permission. `-d` is accepted; this client already writes the destination directly.",
    },
    CommandHelp {
        name: "df",
        usage: "-df [-h] [<path> ...]",
        description: "Show filesystem capacity, used space, and available space.",
    },
    CommandHelp {
        name: "du",
        usage: "-du [-s] [-h] [-v] [-x] <path> ...",
        description: "Show disk usage. `-x` is accepted and ignored because snapshots are not served.",
    },
    CommandHelp {
        name: "find",
        usage: "-find <path> ... [-name pattern] [-iname pattern] [-print | -print0]",
        description: "Find files under the given paths.",
    },
    CommandHelp {
        name: "get",
        usage: "-get [-f] [-p] <src> ... <localdst>",
        description: "Copy HDFS files to the local filesystem. `-` writes stdout.",
    },
    CommandHelp {
        name: "getmerge",
        usage: "-getmerge [-nl] [-skip-empty-file] <src> <localdst>",
        description: "Merge files under the source paths into one local file.",
    },
    CommandHelp {
        name: "head",
        usage: "-head <file>",
        description: "Print the first kilobyte of a file.",
    },
    CommandHelp {
        name: "help",
        usage: "-help [cmd ...]",
        description: "Print help for one command or for every implemented command.",
    },
    CommandHelp {
        name: "ls",
        usage: "-ls [-C] [-d] [-h] [-q] [-R] [-t] [-S] [-r] [-u] <path> ...",
        description: "List files. `-R` is recursive. `-r` reverses the sort order.",
    },
    CommandHelp {
        name: "mkdir",
        usage: "-mkdir [-p] <path> ...",
        description: "Create directories.",
    },
    CommandHelp {
        name: "moveFromLocal",
        usage: "-moveFromLocal [-f] [-p] <localsrc> ... <dst>",
        description: "Copy local files into HDFS and delete the local sources.",
    },
    CommandHelp {
        name: "moveToLocal",
        usage: "-moveToLocal <src> <localdst>",
        description: "Copy an HDFS file to the local filesystem and delete the remote source.",
    },
    CommandHelp {
        name: "mv",
        usage: "-mv <src> ... <dst>",
        description: "Rename files.",
    },
    CommandHelp {
        name: "put",
        usage: "-put [-f] [-p] <localsrc> ... <dst>",
        description: "Copy local files into HDFS. `-` reads stdin.",
    },
    CommandHelp {
        name: "rm",
        usage: "-rm [-f] [-r|-R] [-skipTrash] <src> ...",
        description: "Delete files. Without `-skipTrash`, files move to the user trash when `fs.trash.interval` is greater than 0.",
    },
    CommandHelp {
        name: "rmdir",
        usage: "-rmdir [--ignore-fail-on-non-empty] <dir> ...",
        description: "Remove empty directories.",
    },
    CommandHelp {
        name: "setrep",
        usage: "-setrep [-R] [-w] <rep> <path> ...",
        description: "Change the replication factor of files.",
    },
    CommandHelp {
        name: "stat",
        usage: "-stat [format] <path> ...",
        description: "Print file status using a format string.",
    },
    CommandHelp {
        name: "tail",
        usage: "-tail [-f] <file>",
        description: "Print the last kilobyte of a file. `-f` follows growth.",
    },
    CommandHelp {
        name: "test",
        usage: "-test -[defsz] <path>",
        description: "Test a path. Exit status is 0 when the test is true.",
    },
    CommandHelp {
        name: "text",
        usage: "-text <src> ...",
        description: "Print a file as text. Gzip members are decompressed. SequenceFile and Avro are not decoded.",
    },
    CommandHelp {
        name: "touch",
        usage: "-touch [-c] <path> ...",
        description: "Create a zero-length file when it does not exist, and update access/modification timestamps via NameNode `setTimes`.",
    },
    CommandHelp {
        name: "touchz",
        usage: "-touchz <path> ...",
        description: "Create a zero-length file, or succeed when a zero-length file already exists.",
    },
    CommandHelp {
        name: "truncate",
        usage: "-truncate [-w] <length> <path> ...",
        description: "Truncate files to the given length. `-w` waits until the new length is visible.",
    },
    CommandHelp {
        name: "usage",
        usage: "-usage [cmd ...]",
        description: "Print the usage of one command or of every implemented command.",
    },
];

pub fn help_text(commands: &[String], long: bool) -> Result<String, String> {
    let mut out = String::new();
    if commands.is_empty() {
        out.push_str("Usage: hdfs dfs [command]\n");
        for command in COMMANDS {
            out.push('\t');
            out.push('[');
            out.push_str(command.usage);
            out.push_str("]\n");
        }
        if long {
            for command in COMMANDS {
                out.push('\n');
                out.push_str(command.usage);
                out.push_str(" :\n  ");
                out.push_str(command.description);
                out.push('\n');
            }
        }
        return Ok(out);
    }
    for name in commands {
        let key = name.trim_start_matches('-');
        let Some(command) = COMMANDS.iter().find(|command| command.name == key) else {
            return Err(format!("unknown dfs command {name}"));
        };
        if long {
            out.push_str(command.usage);
            out.push_str(" :\n  ");
            out.push_str(command.description);
            out.push('\n');
        } else {
            out.push_str("Usage: hdfs dfs ");
            out.push_str(command.usage);
            out.push('\n');
        }
    }
    Ok(out)
}
