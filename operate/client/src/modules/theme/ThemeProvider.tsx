/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */

import {useLayoutEffect} from 'react';
import {observer} from 'mobx-react';

import {IS_NAV_V2_ENABLED} from 'modules/feature-flags';
import {currentTheme} from 'modules/stores/currentTheme';
import {Theme} from '@carbon/react';

type Props = {
  children?: React.ReactNode;
};

const ThemeProvider = observer<React.FC<Props>>(({children}) => {
  const carbonTheme = currentTheme.theme === 'light' ? 'g10' : 'g100';

  // C4Provider reads Carbon's theme from the document root.
  useLayoutEffect(() => {
    if (!IS_NAV_V2_ENABLED) {
      return undefined;
    }

    document.documentElement.setAttribute('data-carbon-theme', carbonTheme);
    return () => {
      document.documentElement.removeAttribute('data-carbon-theme');
    };
  }, [carbonTheme]);

  return (
    <Theme theme={carbonTheme} className="carbonThemeProvider">
      {children}
    </Theme>
  );
});

export {ThemeProvider};
