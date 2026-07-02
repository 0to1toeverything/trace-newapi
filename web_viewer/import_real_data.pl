#!/usr/bin/perl
# 从 NDJSON 文件读取并写入 SQLite
# 用法: perl import_real_data.pl

use strict;
use warnings;
use JSON::PP;

# 把 Perl 对 trace 文件的访问能力通过管道传给 Python
# 1. Perl 读取每个 NDJSON 文件
# 2. 解析为 JSON
# 3. 按 sqlite3 可接受的格式输出为管线数据

my $dir = "/home/ubuntu/allinone/trace-llm-proxy/traces";
my $db = "/home/ubuntu/allinone/trace-llm-proxy/web_viewer/traces.db";

opendir(my $dh, $dir) or die "Cannot open $dir: $!";
my @files = sort grep { /^trace-.*\.ndjson$/ } readdir($dh);
closedir($dh);

# 创建临时 SQL 文件并执行
my $sql_file = "/tmp/import_traces.sql";
my $total = 0;

open(my $sql_fh, ">", $sql_file) or die "Cannot write $sql_file: $!";

print $sql_fh "DROP TABLE IF EXISTS traces;\n";
print $sql_fh "CREATE TABLE IF NOT EXISTS traces (
    row_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    trace_id        TEXT,
    started_at      TEXT,
    ended_at        TEXT,
    duration_ms     INTEGER,
    method          TEXT,
    path            TEXT,
    query           TEXT,
    status          INTEGER,
    error           TEXT,
    model           TEXT,
    stream          INTEGER,
    auth_hash       TEXT,
    client_ip       TEXT,
    user_agent      TEXT,
    request_bytes   INTEGER,
    response_bytes  INTEGER,
    request_content_type  TEXT,
    response_content_type TEXT,
    request_body    TEXT,
    response_body   TEXT,
    usage_json      TEXT,
    provider_metadata_json TEXT,
    extra_json      TEXT,
    source_file     TEXT,
    source_line     INTEGER
);\n";
print $sql_fh "CREATE INDEX IF NOT EXISTS idx_model       ON traces(model);\n";
print $sql_fh "CREATE INDEX IF NOT EXISTS idx_status      ON traces(status);\n";
print $sql_fh "CREATE INDEX IF NOT EXISTS idx_path        ON traces(path);\n";
print $sql_fh "CREATE INDEX IF NOT EXISTS idx_started_at  ON traces(started_at);\n";
print $sql_fh "CREATE INDEX IF NOT EXISTS idx_duration_ms ON traces(duration_ms);\n";
print $sql_fh "CREATE INDEX IF NOT EXISTS idx_auth_hash   ON traces(auth_hash);\n";
print $sql_fh "CREATE INDEX IF NOT EXISTS idx_error       ON traces(error);\n";
print $sql_fh "BEGIN TRANSACTION;\n";

for my $file (@files) {
    my $path = "$dir/$file";
    open(my $fh, "<", $path) or do { warn "Cannot open $path: $!\n"; next; };
    my $lineno = 0;
    while (my $line = <$fh>) {
        chomp $line;
        next unless $line;
        $lineno++;
        $total++;
        
        my $rec = eval { decode_json($line) };
        next unless $rec;
        
        # Extract fields
        my $tid = escape_sql($rec->{trace_id} // "");
        my $sta = escape_sql($rec->{started_at} // "");
        my $end = escape_sql($rec->{ended_at} // "");
        my $dur = int($rec->{duration_ms} // 0);
        my $method = escape_sql($rec->{method} // "");
        my $path_v = escape_sql($rec->{path} // "");
        my $query = escape_sql($rec->{query} // "");
        my $status = int($rec->{status} // 0);
        my $error = escape_sql($rec->{error} // "");
        my $model = escape_sql($rec->{model} // "");
        my $stream = defined($rec->{stream}) ? ($rec->{stream} ? 1 : 0) : "NULL";
        my $auth = escape_sql($rec->{auth_hash} // "");
        my $ip = escape_sql($rec->{client_ip} // "");
        my $ua = escape_sql($rec->{user_agent} // "");
        my $req_bytes = int($rec->{request_bytes} // 0);
        my $resp_bytes = int($rec->{response_bytes} // 0);
        my $req_ct = escape_sql($rec->{request_content_type} // "");
        my $resp_ct = escape_sql($rec->{response_content_type} // "");
        
        my $req_body = "NULL";
        if (defined $rec->{request_body}) {
            my $json = JSON::PP->new->canonical->encode($rec->{request_body});
            $req_body = "'" . escape_sql($json) . "'";
        }
        
        my $resp_body = "NULL";
        if (defined $rec->{response_body}) {
            my $json = JSON::PP->new->canonical->encode($rec->{response_body});
            $resp_body = "'" . escape_sql($json) . "'";
        }
        
        my $usage = "NULL";
        if (defined $rec->{usage} && ref($rec->{usage}) eq 'HASH') {
            my $json = JSON::PP->new->canonical->encode($rec->{usage});
            $usage = "'" . escape_sql($json) . "'";
        }
        
        my $pf_meta = "NULL";
        if (defined $rec->{provider_metadata} && ref($rec->{provider_metadata}) eq 'HASH') {
            my $json = JSON::PP->new->canonical->encode($rec->{provider_metadata});
            $pf_meta = "'" . escape_sql($json) . "'";
        }
        
        my $extra = "NULL";
        if (defined $rec->{extra} && ref($rec->{extra}) eq 'HASH') {
            my $json = JSON::PP->new->canonical->encode($rec->{extra});
            $extra = "'" . escape_sql($json) . "'";
        }
        
        my $src_file = escape_sql($file);
        
        print $sql_fh "INSERT INTO traces (trace_id,started_at,ended_at,duration_ms,method,path,query,status,error,model,stream,auth_hash,client_ip,user_agent,request_bytes,response_bytes,request_content_type,response_content_type,request_body,response_body,usage_json,provider_metadata_json,extra_json,source_file,source_line) VALUES ('$tid','$sta','$end',$dur,'$method','$path_v','$query',$status,'$error','$model',$stream,'$auth','$ip','$ua',$req_bytes,$resp_bytes,'$req_ct','$resp_ct',$req_body,$resp_body,$usage,$pf_meta,$extra,'$src_file',$lineno);\n";
        
        if ($total % 10000 == 0) {
            print STDERR "  Processing: $total records, file: $file line: $lineno\n";
        }
    }
    close($fh);
    print STDERR "  Done: $file ($lineno lines)\n";
}

print $sql_fh "COMMIT;\n";
close($sql_fh);

print STDERR "\nTotal: $total records. Importing to SQLite...\n";
system("sqlite3", $db, ".read $sql_file");
print STDERR "Done! Database: $db\n";

# 清理
unlink $sql_file;

sub escape_sql {
    my ($s) = @_;
    return "" unless defined $s;
    $s =~ s/'/''/g;
    $s =~ s/\\/\\\\/g;
    return $s;
}
