#!/bin/bash
set -e
password=${MYSQL_READER_PASSWORD//\\/\\\\}
password=${password//\'/\'\'}
MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql --protocol=socket -uroot <<SQL
GRANT SELECT ON aquaguard_master.* TO 'aquaguard'@'%';
CREATE USER IF NOT EXISTS 'aquaguard_reader'@'%' IDENTIFIED BY '$password';
GRANT SELECT ON aquaguard_master.* TO 'aquaguard_reader'@'%';
GRANT SELECT ON aquaguard_dw.* TO 'aquaguard_reader'@'%';
SQL
