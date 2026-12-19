DEFINE TABLE item SCHEMALESS;
CREATE item:one SET n = 1;
THROW "keystone-test: this migration fails";
