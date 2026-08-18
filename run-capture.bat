@echo off
set JAVA_HOME=C:\Program Files\Java\jdk-21.0.12
set PATH=%JAVA_HOME%\bin;C:\Windows\System32\Npcap;C:\pa\tools\apache-maven-3.9.6\bin;%PATH%
cd /d "%~dp0java-capture"
echo Starting Java Packet Ingestion & ETL Service...
call "C:\pa\tools\apache-maven-3.9.6\bin\mvn.cmd" compile exec:java -Dexec.mainClass="com.ntanalyzer.Main"
pause
