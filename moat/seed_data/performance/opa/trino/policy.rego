package moat.trino

import rego.v1

principals := data.trino.principals
data_objects := data.trino.data_objects

allowed_principals := {"svc_admin"}

user := input.context.identity.user
table := input.action.resource.table
table_name := sprintf("%s.%s.%s", [table.catalogName, table.schemaName, table.tableName])
data_object := data_objects[table_name]
principal := principals[user]

allow if user in allowed_principals

allow if table.schemaName == "sys_meta"

allow if "Class::OPEN" in data_object.attributes

allow if {
	"Class::LEVEL-1" in data_object.attributes
	user_areas := [area | some area in principal.attributes; startswith(area, "Area::")]
	user_areas[0] in data_object.attributes
}

allow if {
	some attribute in principal.attributes
	startswith(attribute, "Use::")
	attribute in data_object.attributes
}

allow if {
	some group in principal.groups
	sprintf("Group::%s", [group]) in data_object.attributes
}

allow if {
	user == "auditor_x"
	table.catalogName == "fin"
}

allow if table_name == "ops.core.heartbeat"

batch contains i if {
	some i
	resource := input.action.filterResources[i]
	allow with input.action.resource as resource
}
