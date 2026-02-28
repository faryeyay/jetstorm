package controller

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// setCondition inserts or updates a status condition by type.
func setCondition(conditions *[]metav1.Condition, c metav1.Condition) {
	for i, existing := range *conditions {
		if existing.Type == c.Type {
			if existing.Status != c.Status {
				(*conditions)[i] = c
			} else {
				(*conditions)[i].ObservedGeneration = c.ObservedGeneration
				(*conditions)[i].Reason = c.Reason
				(*conditions)[i].Message = c.Message
			}
			return
		}
	}
	*conditions = append(*conditions, c)
}
