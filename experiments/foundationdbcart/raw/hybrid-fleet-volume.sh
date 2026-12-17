#!/bin/bash
set -eu
region=$1 rank=$2 instance=$3 az=$4
[[ $rank =~ ^[012346]$ && $instance =~ ^i-[0-9a-f]+$ && $az == "$region"? && $LOAD_RUN == ${EXPECTED_RUN:?} ]]
export AWS_REGION=$region
r=urdr-$LOAD_RUN
log="$d/ssd-$rank"
test ! -e "$log.json"
aws ec2 create-volume --client-token "$r-$rank" --size 50 --volume-type gp3 --iops 6000 --throughput 125 --encrypted --availability-zone "$az" --tag-specifications "ResourceType=volume,Tags=[{Key=UrdrRun,Value=$r},{Key=Role,Value=fdb-$rank}]" --output json > "$log.json"
v=$(jq -er '.VolumeId|select(test("^vol-[0-9a-f]+$"))' "$log.json")
cleanup(){
 state=$(aws ec2 describe-volumes --volume-ids "$v" --filters "Name=tag:UrdrRun,Values=$r" --query 'Volumes[0].State' --output text)
 if [[ $state == available ]];then aws ec2 delete-volume --volume-id "$v";fi
}
trap cleanup EXIT
aws ec2 wait volume-available --volume-ids "$v"
aws ec2 attach-volume --volume-id "$v" --instance-id "$instance" --device /dev/sdf > "$log-attach.json"
for i in {1..30}; do
 state=$(aws ec2 describe-volumes --volume-ids "$v" --query 'Volumes[0].Attachments[0].State' --output text)
 if [[ $state == attached ]]; then break;fi
 sleep 1
done
[[ $state == attached ]]
aws ec2 modify-instance-attribute --instance-id "$instance" --block-device-mappings '[{"DeviceName":"/dev/sdf","Ebs":{"DeleteOnTermination":true}}]'
for i in {1..15};do
 aws ec2 describe-volumes --volume-ids "$v" --filters "Name=tag:UrdrRun,Values=$r" --output json >"$log-info.json"
 if jq -e --arg id "$instance" '.Volumes[0]|.Iops==6000 and .Throughput==125 and .Size==50 and .Encrypted and .Attachments[0].InstanceId==$id and .Attachments[0].DeleteOnTermination and .Attachments[0].Device=="/dev/sdf"' "$log-info.json" >/dev/null;then
 trap - EXIT
 echo "$v"
 exit 0
 fi
 sleep 1
done
exit 1
