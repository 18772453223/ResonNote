package com.quanxiaoha.framework.common.validator;

import jakarta.validation.ConstraintValidator;
import jakarta.validation.ConstraintValidatorContext;

public class PhoneNumberValidator implements ConstraintValidator<PhoneNumber, String> {

    @Override
    public void initialize (PhoneNumber constraintAnnotation) {
       // ConstraintValidator.super.initialize(constraintAnnotation);
    }
    /**
     * @param s 
     * @param context
     * @return
     */
    @Override
    public boolean isValid (String s, ConstraintValidatorContext context) {
        return s != null && s.matches("\\d{11}");
    }
}
