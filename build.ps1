param([switch]$Verify)

$ErrorActionPreference = 'Stop'
if ($env:JAVA_HOME) {
    $bin = Join-Path $env:JAVA_HOME 'bin'
    $javac = Join-Path $bin 'javac.exe'
    $jar = Join-Path $bin 'jar.exe'
    $java = Join-Path $bin 'java.exe'
} else {
    $javac = (Get-Command javac -ErrorAction Stop).Source
    $jar = (Get-Command jar -ErrorAction Stop).Source
    $java = (Get-Command java -ErrorAction Stop).Source
}

$target = Join-Path $PSScriptRoot 'target'
$classes = Join-Path $target 'classes'
[void][IO.Directory]::CreateDirectory($classes)
$main = Join-Path $PSScriptRoot 'src/main/java'
$sourceFiles = @(Get-ChildItem -LiteralPath $main -Recurse -Filter '*.java' -File | ForEach-Object FullName)
& $javac -encoding UTF-8 --release 21 -d $classes @sourceFiles
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

$archive = Join-Path $target 'taskflow.jar'
& $jar --create --file $archive --main-class taskflow.Main -C $classes .
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
Write-Output "Built $archive"

if ($Verify) {
    $testClasses = Join-Path $target 'test-classes'
    [void][IO.Directory]::CreateDirectory($testClasses)
    $test = Join-Path $PSScriptRoot 'src/test/java/taskflow/Verify.java'
    & $javac -encoding UTF-8 --release 21 -cp $classes -d $testClasses $test
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    $testData = Join-Path $target 'verification'
    & $java -cp "$classes;$testClasses" taskflow.Verify $testData
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}
