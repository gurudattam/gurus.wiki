Welcome to the gurus wiki!
#!/usr/bin/perl
#===============================================================================================#
#                              Check for Input Parameters
#===============================================================================================#
# Check for Input Parameters, exit early if not right
#===============================================================================================#
my $nofArgs = $#ARGV + 1;

if($nofArgs == 0 || $nofArgs > 6){
        print "WRONG INVOCATION!!\nThis Script Accepts Five Arguments\n\nUsage: $0 <RULE NO> <TABLE NAME> <COLUMN NAME> <SRC DB NAME> <ENVIRONMENT> <TGT DB NAME>\n\n";
        exit 1;
}

print "Start Processing...\n";

#Get the PERKEY to use in filter conditions
$oldPerKey=0;
$newPerKey=0;
$oldPeriodDate=0;
$newPeriodDate=0;

if ($nofArgs == 6) {

	# Find Old Perkey
	$oldPerKeyCmd="find /".$ARGV[4]."/er/src/caqf/gradp/conf -name '*".$ARGV[3].".*'|grep perkey|xargs grep old_perkey|cut -d '=' -f2";
	$oldPeriodDateCmd="find /".$ARGV[4]."/er/src/caqf/gradp/conf -name '*".$ARGV[3].".*'|grep perkey|xargs grep old_perioddate|cut -d '=' -f2";
	$oldPerKey=`$oldPerKeyCmd`;
	$oldPeriodDate=`$oldPeriodDateCmd`;

	# Find new Perkey	
        $newPerKeyCmd="find /".$ARGV[4]."/er/src/caqf/gradp/conf -name '*".$ARGV[3].".*'|grep perkey|xargs grep last_perkey|cut -d '=' -f2";
        $newPeriodDateCmd="find /".$ARGV[4]."/er/src/caqf/gradp/conf -name '*".$ARGV[3].".*'|grep perkey|xargs grep last_perioddate|cut -d '=' -f2";
	
        #$newPerKeyCmd="find /".$ARGV[4]."/er/src/caqf/gradp/conf -name 'perkey.properties'|xargs grep perkey|cut -d '=' -f2";
        #$newPeriodDateCmd="find /".$ARGV[4]."/er/src/caqf/gradp/conf -name 'perkey.properties'|xargs grep perioddate|cut -d '=' -f2";
        $newPerKey=`$newPerKeyCmd`;
        $newPeriodDate=`$newPeriodDateCmd`;
}	

chomp($oldPerKey);
chomp($newPerKey);
chomp($oldPeriodDate);
chomp($newPeriodDate);

# Frame the directory name
$tempSrcDir="DQ_CHECKSUM_SRC_".$ARGV[1];
$tempTrgDir="DQ_CHECKSUM_TRG_".$ARGV[1];

#Pre Cleanup
$rmCom1="hadoop fs -rm -r /h".$ARGV[4]."/er/data/caqf/gradp/input/".$tempSrcDir;
$rmCom2="hadoop fs -rm -r /h".$ARGV[4]."/er/data/caqf/gradp/input/".$tempTrgDir;

`$rmCom1 2>/dev/null`;
`$rmCom2 2>/dev/null`;

# Create Target Directory
#$mkSrcCom="hadoop fs -mkdir -p /h".$ARGV[4]."/er/data/caqf/gradp/input/".$tempSrcDir;
#$mkTrgCom="hadoop fs -mkdir -p /h".$ARGV[4]."/er/data/caqf/gradp/input/".$tempTrgDir;

#`$mkSrcCom`;
#`$mkTrgCom`;

## Read the rule ID from command line
## Get all the relative details in variables
$var=`/usr/bin/hive -S -e 'select * from gradp1.dq_rules_metadata where rule_id = $ARGV[0]'|sed 's/[\t]/|/g'`;
chomp($var);

@rule_row = split(/\|/,$var);
chomp($rule_row[1]);

if(($ARGV[3] =~ /irr/i) || ($ARGV[3] =~ /raroc/i)) {
	# Hive Query
	$rule_row[4]=~s/TABLENAME/$ARGV[1]/g;
	$rule_row[4]=~s/COLUMNNAME/$ARGV[2]/g;
	$rule_row[4]=~s/DBNAME/$ARGV[3]/g;
	$rule_row[4]=~s/ENVRMNT/$ARGV[4]/g;
	$rule_row[4]=~s/OLDPERKEY/$oldPerKey/g;
	$rule_row[4]=~s/NEWPERKEY/$newPerKey/g;
	$rule_row[4]=~s/OLDPERIODDATE/$oldPeriodDate/g;
	$rule_row[4]=~s/NEWPERIODDATE/$newPeriodDate/g;

	# Sqoop Query
	$rule_row[5]=~s/TABLENAME/$ARGV[1]/g;
	$rule_row[5]=~s/COLUMNNAME/$ARGV[2]/g;
	$rule_row[5]=~s/DBNAME/$ARGV[3]/g;
	$rule_row[5]=~s/ENVRMNT/$ARGV[4]/g;
	$rule_row[5]=~s/NEWSRCNAME/$tempSrcDir/g;
	$rule_row[5]=~s/OLDPERKEY/$oldPerKey/g;
	$rule_row[5]=~s/NEWPERKEY/$newPerKey/g;
	$rule_row[5]=~s/OLDPERIODDATE/$oldPeriodDate/g;
	$rule_row[5]=~s/NEWPERIODDATE/$newPeriodDate/g;

}
elsif($ARGV[3] =~ /peaks/i){
	$dbServer=`cat /$ARGV[4]/er/common/caqf/gradp/conf/gradp_oozie.properties |grep peaks_db_server|cut -d '=' -f2`;
	$dbName=`cat /$ARGV[4]/er/common/caqf/gradp/conf/gradp_oozie.properties |grep peaks_db_name|cut -d '=' -f2`;
	$uName=`cat /$ARGV[4]/er/common/caqf/gradp/conf/gradp_oozie.properties |grep peaks_db_user|cut -d '=' -f2`;
	$pWord=`cat /$ARGV[4]/er/common/caqf/gradp/conf/gradp_oozie.properties |grep peaks_db_pswd=|cut -d '=' -f2`;
	
	# -- Added by Guru for Peaks changes -- #
	if($ARGV[3] =~ /peaks_dma/i){
		$schName=`cat /$ARGV[4]/er/common/caqf/gradp/conf/gradp_oozie.properties |grep peaks_schema2_name|cut -d '=' -f2`;
		@tempArg=split(/_/,$ARGV[3]);
		$ARGV[3]=$tempArg[0];		
	}
	else{
		$schName=`cat /$ARGV[4]/er/common/caqf/gradp/conf/gradp_oozie.properties |grep peaks_schema_name|cut -d '=' -f2`;
	}
	#################################
	
	chomp($dbServer);
	chomp($dbName);
	chomp($uName);
	chomp($pWord);
	chomp($schName);

	#Hive Query
        $rule_row[4]=~s/TABLENAME/$ARGV[1]/g;
        $rule_row[4]=~s/COLUMNNAME/$ARGV[2]/g;
        $rule_row[4]=~s/DBNAME/$ARGV[3]/g;
        $rule_row[4]=~s/ENVRMNT/$ARGV[4]/g;
        $rule_row[4]=~s/OLDPERKEY/$oldPerKey/g;
        $rule_row[4]=~s/NEWPERKEY/$newPerKey/g;
        $rule_row[4]=~s/OLDPERIODDATE/$oldPeriodDate/g;
        $rule_row[4]=~s/NEWPERIODDATE/$newPeriodDate/g;
	
	#Sqoop Query
        $rule_row[5]=~s/DBSERVER/$dbServer/g;
        $rule_row[5]=~s/DATABASENAME/$dbName/g;
        $rule_row[5]=~s/USERNAME/$uName/g;
        $rule_row[5]=~s/PASSWORD/$pWord/g;
        $rule_row[5]=~s/TABLENAME/$ARGV[1]/g;
        $rule_row[5]=~s/COLUMNNAME/$ARGV[2]/g;
	$rule_row[5]=~s/SCHEMANAME/$schName/g;
        $rule_row[5]=~s/ENVRMNT/$ARGV[4]/g;
        $rule_row[5]=~s/NEWSRCNAME/$tempSrcDir/g;
        $rule_row[5]=~s/OLDPERKEY/$oldPerKey/g;
        $rule_row[5]=~s/NEWPERKEY/$newPerKey/g;
        $rule_row[5]=~s/OLDPERIODDATE/$oldPeriodDate/g;
        $rule_row[5]=~s/NEWPERIODDATE/$newPeriodDate/g;

}
elsif ($ARGV[3] =~ /gcw/i){
	$dbServer=`cat /$ARGV[4]/er/common/caqf/gradp/conf/gradp_oozie.properties |grep sqlsrvr_gcw_jtds_db_con|cut -d '=' -f2`;
	$uName=`cat /$ARGV[4]/er/common/caqf/gradp/conf/gradp_oozie.properties |grep sqlsrvr_gcw_core_db_user|cut -d '=' -f2`;
	$pWord=`cat /$ARGV[4]/er/common/caqf/gradp/conf/gradp_oozie.properties |grep sqlsrvr_gcw_corp_pwd|cut -d '=' -f2`;
	$driverName=`cat /$ARGV[4]/er/common/caqf/gradp/conf/gradp_oozie.properties |grep sqlsrvr_driver_name|cut -d '=' -f2`;
	
	# -- Added by Guru for MRA_NPI changes --#
	if ($ARGV[3] =~ /gcw_npi/i){
		$schName=`cat /$ARGV[4]/er/common/caqf/gradp/conf/gradp_oozie.properties |grep sqlsrvr_schema_name_npi|cut -d '=' -f2`;
		@tempArg=split(/_/,$ARGV[3]);
		$ARGV[3]=$tempArg[0];
	}
	else {
		$schName=`cat /$ARGV[4]/er/common/caqf/gradp/conf/gradp_oozie.properties |grep sqlsrvr_schema_name=|cut -d '=' -f2`;
	}
	######################################
	
	chomp($dbServer);
	chomp($uName);
	chomp($pWord);
	chomp($schName);
	chomp($driverName);

	#Hive Query
        $rule_row[4]=~s/TABLENAME/$ARGV[1]/g;
        $rule_row[4]=~s/COLUMNNAME/$ARGV[2]/g;
        $rule_row[4]=~s/DBNAME/$ARGV[3]/g;
        $rule_row[4]=~s/ENVRMNT/$ARGV[4]/g;
        $rule_row[4]=~s/OLDPERKEY/$oldPerKey/g;
        $rule_row[4]=~s/NEWPERKEY/$newPerKey/g;
        $rule_row[4]=~s/OLDPERIODDATE/$oldPeriodDate/g;
        $rule_row[4]=~s/NEWPERIODDATE/$newPeriodDate/g;
	
	#Sqoop Query
        $rule_row[5]=~s/DBSERVER/$dbServer/g;
        $rule_row[5]=~s/USERNAME/$uName/g;
        $rule_row[5]=~s/PASSWORD/$pWord/g;
        $rule_row[5]=~s/TABLENAME/$ARGV[1]/g;
        $rule_row[5]=~s/COLUMNNAME/$ARGV[2]/g;
	$rule_row[5]=~s/SCHEMANAME/$schName/g;
        $rule_row[5]=~s/ENVRMNT/$ARGV[4]/g;
        $rule_row[5]=~s/NEWSRCNAME/$tempSrcDir/g;
        $rule_row[5]=~s/OLDPERKEY/$oldPerKey/g;
        $rule_row[5]=~s/NEWPERKEY/$newPerKey/g;
        $rule_row[5]=~s/OLDPERIODDATE/$oldPeriodDate/g;
        $rule_row[5]=~s/NEWPERIODDATE/$newPeriodDate/g;
	$rule_row[5]=~s/DRIVERNAME/$driverName/g;
}
elsif ($ARGV[3] =~ /pme/i){
	$dbServer=`cat /$ARGV[4]/er/common/caqf/gradp/conf/gradp_oozie.properties |grep pmehub_db_con|cut -d '=' -f2`;
	$uName=`cat /$ARGV[4]/er/common/caqf/gradp/conf/gradp_oozie.properties |grep pmehub_db_usr|cut -d '=' -f2`;
	$pWord=`cat /$ARGV[4]/er/common/caqf/gradp/conf/gradp_oozie.properties |grep pmehub_db_pwd|cut -d '=' -f2`;
	$schName=`cat /$ARGV[4]/er/common/caqf/gradp/conf/gradp_oozie.properties |grep pmehub_db_src_sch_nm|cut -d '=' -f2`;
	$driverName=`cat /$ARGV[4]/er/common/caqf/gradp/conf/gradp_oozie.properties |grep pmehub_db_driver_name|cut -d '=' -f2`;

	chomp($dbServer);
	chomp($uName);
	chomp($pWord);
	chomp($schName);
	chomp($driverName);

	#Hive Query
        $rule_row[4]=~s/TABLENAME/$ARGV[1]/g;
        $rule_row[4]=~s/COLUMNNAME/$ARGV[2]/g;
        $rule_row[4]=~s/DBNAME/$ARGV[3]/g;
        $rule_row[4]=~s/ENVRMNT/$ARGV[4]/g;
        $rule_row[4]=~s/OLDPERKEY/$oldPerKey/g;
        $rule_row[4]=~s/NEWPERKEY/$newPerKey/g;
        $rule_row[4]=~s/OLDPERIODDATE/$oldPeriodDate/g;
        $rule_row[4]=~s/NEWPERIODDATE/$newPeriodDate/g;
	
	#Sqoop Query
        $rule_row[5]=~s/DBSERVER/$dbServer/g;
        $rule_row[5]=~s/USERNAME/$uName/g;
        $rule_row[5]=~s/PASSWORD/$pWord/g;
        $rule_row[5]=~s/TABLENAME/$ARGV[1]/g;
        $rule_row[5]=~s/COLUMNNAME/$ARGV[2]/g;
	$rule_row[5]=~s/SCHEMANAME/$schName/g;
        $rule_row[5]=~s/ENVRMNT/$ARGV[4]/g;
        $rule_row[5]=~s/NEWSRCNAME/$tempSrcDir/g;
        $rule_row[5]=~s/OLDPERKEY/$oldPerKey/g;
        $rule_row[5]=~s/NEWPERKEY/$newPerKey/g;
        $rule_row[5]=~s/OLDPERIODDATE/$oldPeriodDate/g;
        $rule_row[5]=~s/NEWPERIODDATE/$newPeriodDate/g;
	$rule_row[5]=~s/DRIVERNAME/$driverName/g;

}

print "\n\nTgt Query: ".$rule_row[4]."\n\n";
print "\n\nSrc Query: ".$rule_row[5]."\n\n";

#$src_query="INSERT INTO TABLE gradp1.".$tempTrgDir." ".$rule_row[4];
$tgt_query=$rule_row[5];

print "==================================================================================================================\n";
print "Target Query:\n";
print "==================================================================================================================\n";
#print "$src_query\n\n";
print "==================================================================================================================\n";

print "Source Query:\n";
print "==================================================================================================================\n";
#print "$tgt_query\n\n";
print "==================================================================================================================\n";

## Run the source query
$tgt_output=`$tgt_query`;

#--print "$src_output\n\n";

## Run the target query
$tempOutFile="/tmp/dq_checksum_temp".$ARGV[1].".hql";
$hiveFile="/".$ARGV[4]."/er/common/caqf/gradp/scripts/dq_checksum.hql";

open(HQLFILE,"$hiveFile") or die "Cannot Read File";
open(OUTFILE,">$tempOutFile") or die "Cannot Write File";

my @lines = <HQLFILE>;

foreach my $line (@lines)
{
	chomp($line);
	$line =~ s/NEWTRGTABLENAME/$tempTrgDir/g;
	$line =~ s/NEWSRCTABLENAME/$tempSrcDir/g;
	$line =~ s/ENVRMNT/$ARGV[4]/g;
	$line =~ s/TRGRULEPOP/$rule_row[4]/g;
	print OUTFILE $line;
}

close HQLFILE;
close OUTFILE;

`hive -f $tempOutFile`;

`rm $tempOutFile`;

#$src_output=`/usr/bin/hive -S -e '$src_query'`;

#--print "$tgt_output\n\n";
## Compare the values

$max_proc_id = `/usr/bin/hive -S -e 'select max(cast(proc_id as int)) from gradp1.dq_result_details'`;

if ($max_proc_id =~ /null/i) {
        $max_proc_id=1;
}
else {
        $max_proc_id=$max_proc_id+1;
}

print "Max Proc ID: ".$max_proc_id."\n\n";

$res_query = "INSERT INTO TABLE gradp1.DQ_RESULT_DETAILS SELECT $max_proc_id, SRC.PROC_DT, SRC.SRC_TABLE_NAME, SRC.SRC_COUNTS,TRG.TRG_TABLE_NAME,TRG.TRG_COUNTS,SRC.SRC_FIELD_NAME,SRC.SRC_CHECKSUMS,TRG.TRG_FIELD_NAME,TRG.TRG_CHECKSUMS FROM gradp1.$tempSrcDir SRC, gradp1.$tempTrgDir TRG WHERE SRC.SRC_TABLE_NAME=TRG.TRG_TABLE_NAME AND SRC.PROC_DT = TRG.PROC_DT";

#Execute the query
#`/usr/bin/hive -S -e '$res_query'`;

$sum_query = "INSERT INTO TABLE gradp1.DQ_RESULT_SUMMARY SELECT DQD.PROC_ID, to_date(from_unixtime(unix_timestamp())), DQD.SRC_TABLE_NAME, case when cast(src_counts as decimal(18,2)) = cast(trg_counts as decimal(18,2)) and cast(src_checksums as decimal(18,2)) = cast(trg_checksums as decimal(18,2)) then \"PASS\" else \"FAIL\" END AS RESULT FROM gradp1.DQ_RESULT_DETAILS DQD WHERE DQD.PROC_ID = $max_proc_id AND DQD.SRC_TABLE_NAME = \"".$ARGV[1]."\"";

print "\n\nSum Query: $sum_query \n\n";
#Execute the query
$dropTblSrc = "DROP TABLE gradp1.".$tempSrcDir;
$dropTblTrg = "DROP TABLE gradp1.".$tempTrgDir;

`/usr/bin/hive -S -e '$res_query; $sum_query; $dropTblSrc; $dropTblTrg'`;
#`/usr/bin/hive -S -e '$res_query; $sum_query;'`;

#Post Cleanup
`$rmCom1`;
`$rmCom2`;

$passFailStr="select result from gradp1.DQ_RESULT_SUMMARY where proc_id = $max_proc_id and src_table_name = \'$ARGV[1]\'";

print "\n\n$passFailStr\n\n";

$passFail=`/usr/bin/hive -S -e "$passFailStr"`;

chomp($passFail);

print "PASS/FAIL: $passFail, VALUE: $passFail";

if($passFail =~ /PASS/i) {
	print "Passed\n";
	exit 0;
}
else {
	print "Failed\n";
	exit 1;
}

print "End Processing...\n";
