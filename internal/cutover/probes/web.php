// The PHP CLI runs this body with -r. Only database names, an approval word or the
// name of the item that failed leave the container.
function stop($why) { echo '!'.$why; exit(0); }
list($host,$port,$login,$cipherHash) = json_decode($argv[1],true);
$sections = @parse_ini_file($argv[2],true,INI_SCANNER_RAW);
if (!is_array($sections)) stop('layout');
$defs = array(); $parents = array();
foreach ($sections as $name=>$lines) {
    if (!is_array($lines)) stop('layout');
    $parts = array_map('trim',explode(':',$name));
    if (count($parts)>2 || isset($defs[$parts[0]])) stop('layout');
    $defs[$parts[0]]=$lines;
    $parents[$parts[0]]=$parts[1] ?? '';
}
$ini=array(); $visited=array();
for ($n='product'; $n!==''; $n=$parents[$n]) {
    if (!isset($defs[$n]) || isset($visited[$n])) stop('layout');
    $visited[$n]=true; $ini=$ini+$defs[$n];
}
$groups = array();
foreach ($ini as $key=>$value) {
    if (preg_match('/^database\.(.+)\.(dsn|user|username|password|passwd|pass|pwd)$/i',$key,$m)) {
        $groups[strtolower($m[1])][strtolower($m[2])] = $value;
    }
}
$required = array_flip(array('titan','titan_user','titan_monitor','titan_back','titan_java','titan_connect','agent_monitor'));
$databases=array();
foreach ($groups as $group=>$cfg) {
    if (!isset($cfg['dsn'])) stop('dsn');
    $dsn = $cfg['dsn'];
    if (strncasecmp($dsn,'mysql:',6)!==0) stop('dsn');
    $parts = array();
    foreach (explode(';',substr($dsn,6)) as $item) {
        if (trim($item)==='') continue;
        $pair = explode('=',$item,2);
        if (count($pair)!==2) stop('dsn');
        $key = strtolower(trim($pair[0]));
        if (isset($parts[$key])) stop('dsn');
        $parts[$key] = trim($pair[1]);
    }
    if (isset($parts['unix_socket']) || empty($parts['dbname']) || !isset($parts['host'])) stop('dsn');
    if (strcasecmp(trim($parts['host'],'[]'),trim($host,'[]'))!==0 ||
        (isset($parts['port']) ? $parts['port'] : '3306')!==$port) stop('route');
    $parent = preg_replace('/\.(slave|master)$/','',$group);
    $databases[$group]=$parts['dbname'];
    unset($required[$group]);
    $base = $groups[$parent] ?? array();
    foreach (array(array('user','username'),array('password','passwd','pass','pwd')) as $i=>$aliases) {
        $values = array_intersect_key($cfg,array_flip($aliases));
        if (!$values) $values = array_intersect_key($base,array_flip($aliases));
        if (!$values) stop('credential');
        foreach ($values as $v) if ($i===0 ? $v!==$login : hash('sha256',$v)!==$cipherHash) stop('credential');
    }
}
if ($required || !isset($groups['titan_monitor.slave']['dsn'])) stop('groups');
ksort($databases);
echo isset($argv[3]) ? json_encode($databases) : 'ok';
